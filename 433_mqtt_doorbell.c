
// 433_mqtt_doorbell.c — RCSwitch-style 433MHz receiver + MQTT with manual reconnect
// Features:
//  - Per-burst de-dup (publish value once per burst)
//  - Boolean bell_active topic: "1" on event, "0" after 5s of inactivity (retained)
//  - Robust MQTT: manual reconnect if disconnected or publish fails
//
// Build: gcc -O2 -Wall 433_mqtt_doorbell.c -o 433_mqtt_doorbell -lwiringPi -lpaho-mqtt3c
// Run:   sudo ./433_mqtt_doorbell

#include <string.h>
#include <stdbool.h>
#include <stdlib.h>
#include <stdio.h>
#include <stdint.h>
#include <wiringPi.h>
#include <MQTTClient.h>
#include <sys/time.h>
#include <errno.h>

// ---------------- MQTT settings ----------------
#define MQTT_BROKER        "tcp://duat.local:1883"
#define MQTT_TOPIC_VALUE   "home/433_sensor"   // numeric decoded value
#define MQTT_TOPIC_ACTIVE  "home/bell_active"  // boolean: "1" on event, "0" after 5s quiet

// ---------------- RCSwitch equivalents ----------------
#define RCSWITCH_MAX_CHANGES 67

typedef struct { unsigned char high, low; } HighLow;
typedef struct { int pulseLength; HighLow syncFactor; HighLow zero; HighLow one; } Protocol;

// Protocols exactly as in RCSwitch.cpp
static const Protocol proto[] = {
    { 350, {1,31}, {1,3}, {3,1} }, // protocol 1
    { 650, {1,10}, {1,2}, {2,1} }, // protocol 2
    { 100, {30,71},{4,11},{9,6} }, // protocol 3
    { 380, {1,6},  {1,3}, {3,1} }, // protocol 4
    { 500, {6,14}, {1,2}, {2,1} }  // protocol 5
};
enum { numProto = sizeof(proto)/sizeof(proto[0]) };

static int           nReceiveTolerance = 60;
static const unsigned int nSeparationLimit = 4600;
static unsigned int  timings[RCSWITCH_MAX_CHANGES];

static volatile unsigned long nReceivedValue     = 0;
static volatile unsigned int  nReceivedBitlength = 0;
static volatile unsigned int  nReceivedDelay     = 0;
static volatile unsigned int  nReceivedProtocol  = 0;
static volatile unsigned long nReceivedSeq       = 0; // per-burst sequence

// ---------------- time helpers ----------------
static inline unsigned long micros_now(void) {
    struct timeval tv; gettimeofday(&tv, NULL);
    return (unsigned long)tv.tv_sec*1000000UL + (unsigned long)tv.tv_usec;
}
static inline unsigned int diffu(int A, int B) { return (unsigned int)abs(A - B); }

// ---------------- decoder (called only from ISR) ----------------
static bool receiveProtocol_C(const int p, unsigned int changeCount) {
    const Protocol pro = proto[p-1];
    unsigned long code = 0;

    const unsigned int delay = timings[0] / pro.syncFactor.low;
    const unsigned int delayTolerance = delay * nReceiveTolerance / 100;

    for (unsigned int i = 1; i < changeCount - 1; i += 2) {
        code <<= 1;
        if (diffu((int)timings[i],   (int)(delay * pro.zero.high)) < (int)delayTolerance &&
            diffu((int)timings[i+1], (int)(delay * pro.zero.low))  < (int)delayTolerance) {
            // bit 0
        } else if (diffu((int)timings[i],   (int)(delay * pro.one.high)) < (int)delayTolerance &&
                   diffu((int)timings[i+1], (int)(delay * pro.one.low))  < (int)delayTolerance) {
            code |= 1UL; // bit 1
        } else {
            return false; // protocol fails
        }
    }
    if (changeCount > 7) {
        nReceivedValue     = code;
        nReceivedBitlength = (changeCount - 1) / 2;
        nReceivedDelay     = delay;
        nReceivedProtocol  = p;
    }
    return true;
}

// ---------------- ISR (collect timings, decode after 2 repeats) ----------------
static void handleInterrupt_C(void) {
    static unsigned int  changeCount = 0;
    static unsigned long lastTime    = 0;
    static unsigned int  repeatCount = 0;

    const unsigned long t = micros_now();
    const unsigned int duration = (unsigned int)(t - lastTime);

    if (duration > nSeparationLimit) {
        if (diffu((int)duration, (int)timings[0]) < 200) {
            repeatCount++;
            if (repeatCount == 2) {
                bool success = false;
                for (unsigned int i = 1; i <= numProto; i++) {
                    if (receiveProtocol_C((int)i, changeCount)) { success = true; break; }
                }
                if (success && nReceivedBitlength > 0) {
                    nReceivedSeq++; // tag burst
                }
                repeatCount = 0;
            }
        }
        changeCount = 0; // new packet
    }
    if (changeCount >= RCSWITCH_MAX_CHANGES) {
        changeCount = 0;
        repeatCount = 0;
    }
    timings[changeCount++] = duration;
    lastTime = t;
}

// ---------------- available/reset ----------------
static inline bool available_C(void) { return (nReceivedValue != 0UL); }
static inline void resetAvailable_C(void) { nReceivedValue = 0UL; }

// ---------------- MQTT callbacks (optional diagnostics) ----------------
static void on_connection_lost(void *context, char *cause) {
    fprintf(stderr, "[MQTT] Connection lost: %s\n", cause ? cause : "(unknown)");
}
static int on_msg(void *context, char *topicName, int topicLen, MQTTClient_message *message) {
    MQTTClient_freeMessage(&message);
    MQTTClient_free(topicName);
    return 1;
}
static void on_delivery_complete(void *context, MQTTClient_deliveryToken token) {
    // Optional: printf("[MQTT] Delivery complete: %d\n", token);
}

// ---------------- MQTT helpers (manual reconnect) ----------------
static bool mqtt_create_and_connect(MQTTClient *client) {
    int rc;
    MQTTClient_create(client, MQTT_BROKER, "client_id",
                      MQTTCLIENT_PERSISTENCE_NONE, NULL);

    rc = MQTTClient_setCallbacks(*client, NULL, on_connection_lost, on_msg, on_delivery_complete);
    if (rc != MQTTCLIENT_SUCCESS) {
        fprintf(stderr, "[MQTT] setCallbacks failed: %d\n", rc);
        return false;
    }

    MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;
    conn_opts.keepAliveInterval = 20;
    conn_opts.cleansession = 1;
    // NOTE: older Paho versions don't have automaticReconnect/min/max; we keep it simple.

    rc = MQTTClient_connect(*client, &conn_opts);
    if (rc != MQTTCLIENT_SUCCESS) {
        fprintf(stderr, "[MQTT] connect failed: %d\n", rc);
        return false;
    }
    return true;
}

static bool mqtt_ensure_connected(MQTTClient client) {
    if (MQTTClient_isConnected(client)) return true;

    fprintf(stderr, "[MQTT] Not connected, attempting reconnect...\n");

    MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;
    conn_opts.keepAliveInterval = 20;
    conn_opts.cleansession = 1;

    int rc = MQTTClient_connect(client, &conn_opts);
    if (rc != MQTTCLIENT_SUCCESS) {
        fprintf(stderr, "[MQTT] Reconnect failed: %d\n", rc);
        return false;
    }
    fprintf(stderr, "[MQTT] Reconnected.\n");
    return true;
}

static bool mqtt_publish_text(MQTTClient client, const char *topic, const char *payload, int retained) {
    if (!mqtt_ensure_connected(client)) return false;

    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload    = (void*)payload;
    pubmsg.payloadlen = (int)strlen(payload);
    pubmsg.qos        = 1;
    pubmsg.retained   = retained;

    MQTTClient_deliveryToken token;
    int rc = MQTTClient_publishMessage(client, topic, &pubmsg, &token);
    if (rc != MQTTCLIENT_SUCCESS) {
        fprintf(stderr, "[MQTT] publishMessage failed (%d). Will try reconnect+retry.\n", rc);
        if (!mqtt_ensure_connected(client)) return false;
        rc = MQTTClient_publishMessage(client, topic, &pubmsg, &token);
        if (rc != MQTTCLIENT_SUCCESS) {
            fprintf(stderr, "[MQTT] publishMessage retry failed: %d\n", rc);
            return false;
        }
    }

    rc = MQTTClient_waitForCompletion(client, token, 2000L); // 2s
    if (rc != MQTTCLIENT_SUCCESS) {
        fprintf(stderr, "[MQTT] waitForCompletion failed: %d\n", rc);
        return false;
    }
    printf("Message sent to %s: %s\n", topic, payload);
    return true;
}

static bool mqtt_publish_value(MQTTClient client, unsigned long value) {
    char msg[32]; sprintf(msg, "%lu", value);
    return mqtt_publish_text(client, MQTT_TOPIC_VALUE, msg, 0 /* not retained */);
}

// ---------------- de-dup + bell boolean ----------------
// Value topic: publish once per burst (sequence), with guard + cooldown
static unsigned long lastPublishedValue = 0;
static unsigned long lastPublishMicros  = 0;
static const unsigned long DEBOUNCE_US  = 500000; // 0.5 s cooldown
static unsigned long lastPublishedSeq   = 0;

// Bell boolean: "1" on event; if quiet for 5s, publish "0" (retained)
static int bellActive         = 0;                   // 0 or 1
static const unsigned long QUIET_TO_US = 5000000UL;  // 5 seconds
static unsigned long lastEventMicros   = 0;

// Optional heartbeat to check connection every 15s even in quiet periods
static unsigned long lastHeartbeat     = 0;
static const unsigned long HEARTBEAT_US = 15000000UL; // 15 s

// ---------------- main ----------------
int main(void) {
    // wiringPi numbering: pin 2 == BCM GPIO 27
    if (wiringPiSetup() == -1) {
        fprintf(stderr, "wiringPiSetup failed, exiting...\n");
        return 1;
    }
    const int PIN = 2;
    pinMode(PIN, INPUT);

    if (wiringPiISR(PIN, INT_EDGE_BOTH, &handleInterrupt_C) < 0) {
        fprintf(stderr, "Unable to setup ISR: %s\n", strerror(errno));
        return 1;
    }

    MQTTClient client;
    if (!mqtt_create_and_connect(&client)) {
        fprintf(stderr, "Failed to connect to MQTT Broker\n");
        return 1;
    }
    printf("Connected to MQTT Broker\n");

    // Initialize bell_active to 0 (retained)
    mqtt_publish_text(client, MQTT_TOPIC_ACTIVE, "0", 1);
    bellActive = 0;
    lastEventMicros = micros_now();
    lastHeartbeat = lastEventMicros;

    while (1) {
        // ---- 1) Handle decoded bursts (value + set bell_active=1) ----
        if (available_C()) {
            unsigned long now   = micros_now();
            unsigned long value = nReceivedValue;
            unsigned int  bits  = nReceivedBitlength;
            unsigned int  proto = nReceivedProtocol;
            unsigned int  delay = nReceivedDelay;
            unsigned long seq   = nReceivedSeq;
            resetAvailable_C();

            if (proto == 1 && bits == 24) {
                bool newBurst        = (seq != lastPublishedSeq);
                bool changed         = (value != lastPublishedValue);
                bool cooldownExpired = (now - lastPublishMicros) > DEBOUNCE_US;

                if (newBurst && (changed || cooldownExpired)) {
                    printf("Received Value: %lu (proto=%u, bits=%u, delay=%u)\n",
                           value, proto, bits, delay);
                    mqtt_publish_value(client, value); // numeric topic
                    lastPublishedValue = value;
                    lastPublishMicros  = now;
                    lastPublishedSeq   = seq;
                }

                if (bellActive == 0) {
                    mqtt_publish_text(client, MQTT_TOPIC_ACTIVE, "1", 1);
                    bellActive = 1;
                }
                lastEventMicros = now;
            }
        }

        // ---- 2) Inactivity watchdog: 5s with no events => bell_active=0 ----
        unsigned long now = micros_now();
        if (bellActive == 1 && (now - lastEventMicros) > QUIET_TO_US) {
            mqtt_publish_text(client, MQTT_TOPIC_ACTIVE, "0", 1);
            bellActive = 0;
            lastEventMicros = now;
        }

        // ---- 3) Heartbeat: keep connection healthy during long quiet periods ----
        if ((now - lastHeartbeat) > HEARTBEAT_US) {
            if (!MQTTClient_isConnected(client)) {
                fprintf(stderr, "[MQTT] heartbeat: disconnected; attempting reconnect...\n");
                mqtt_ensure_connected(client);
            }
            lastHeartbeat = now;
        }

        delay(1); // small sleep to reduce CPU
    }

    MQTTClient_disconnect(client, 10000);
    MQTTClient_destroy(&client);
    return 0;
}

