#ifndef HUB_CLIENT_H
#define HUB_CLIENT_H

/* Client of pi-home-hub: keeps a copy of its state, and sends commands to it.
 * See docs/PROTOCOL.md in pi-home-hub. Not thread safe. */

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define HUB_SOCKET_PATH "/run/pi-home/hub.sock"

#define HUB_MAX_SENSORS 16
#define HUB_MAX_DEVICES 32
#define HUB_ID_SIZE 48
#define HUB_NAME_SIZE 48

/* Values that are not available are NAN */

typedef struct {
    char id[HUB_ID_SIZE];
    char name[HUB_NAME_SIZE];
    bool online;
    int64_t ts;        /* Unix time in ms of the last reading, 0 if none */
    float temperature; /* °C */
    float humidity;    /* % */
    float pressure;    /* hPa */
} hub_sensor_t;

typedef struct {
    char id[HUB_ID_SIZE];
    char name[HUB_NAME_SIZE];
    bool online;
    bool controllable;
    bool state_known;
    bool on;
    float power;   /* W */
    float voltage; /* V */
    float current; /* A */
} hub_device_t;

typedef struct {
    bool valid;  /* false until received */
    char ip[46]; /* empty if there is none */
    bool wifi_connected;
    char wifi_ssid[33];
    float cpu_temp;         /* °C */
    float cpu_load;         /* % */
    float ram_used_percent; /* % */
    float ram_total_mb;
    long uptime_s;
} hub_system_t;

typedef struct {
    bool ready; /* false while disconnected: the rest is then empty */
    hub_system_t system;
    size_t sensor_count;
    hub_sensor_t sensors[HUB_MAX_SENSORS];
    size_t device_count;
    hub_device_t devices[HUB_MAX_DEVICES];
} hub_state_t;

typedef struct {
    int64_t ts;        /* Unix time in ms */
    float temperature; /* °C */
    float humidity;    /* % */
    float pressure;    /* hPa */
} hub_reading_t;

typedef struct hub_client hub_client_t;

/* Readings of a sensor, oldest first. Only valid during the call. */
typedef void (*hub_history_cb_t)(const char *sensor_id, const hub_reading_t *readings, size_t count,
                                 void *user_data);

/* The connection is made, and restored, by hub_client_poll(). path can be NULL. */
hub_client_t *hub_client_create(const char *path);
void hub_client_destroy(hub_client_t *client);

/* Wait for changes, up to timeout_ms (0 to return immediately).
 * Returns true if the state changed. */
bool hub_client_poll(hub_client_t *client, int timeout_ms);

const hub_state_t *hub_client_state(const hub_client_t *client);

/* Returns 0 if the command was sent. The state changes once the device confirms it. */
int hub_client_set_device(hub_client_t *client, const char *id, bool on);

/* Called by hub_client_poll() with the answers to hub_client_request_history() */
void hub_client_set_history_cb(hub_client_t *client, hub_history_cb_t cb, void *user_data);

/* Ask for the readings of a sensor since a Unix time in ms. They are averaged in groups if there
 * are more than max_points. Returns 0 if the request was sent: there is no answer if the connection
 * is lost, or if the hub refuses it. */
int hub_client_request_history(hub_client_t *client, const char *sensor_id, int64_t since,
                               int max_points);

#endif /* HUB_CLIENT_H */
