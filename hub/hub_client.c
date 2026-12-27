#include "hub_client.h"

#include "cJSON.h"

#include <errno.h>
#include <limits.h>
#include <math.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define RECONNECT_DELAY_MS 1000
#define READ_SIZE 4096
#define MAX_LINE_SIZE (64 * 1024)

typedef struct {
    int req; /* 0 if not used */
    char sensor_id[HUB_ID_SIZE];
} history_request_t;

struct hub_client {
    struct sockaddr_un addr;
    int fd;              /* -1 while disconnected */
    int64_t retry_at_ms; /* time of the next connection */

    char *buf; /* received data, not handled yet */
    size_t len;
    size_t size;

    hub_state_t state;

    hub_history_cb_t history_cb;
    void *history_user_data;
    history_request_t history_requests[HUB_MAX_SENSORS]; /* waiting for an answer */
    int last_req;
};

static int64_t monotonic_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);

    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* ================== Messages ================== */

static void get_string(const cJSON *json, const char *key, char *out, size_t size)
{
    const char *value = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(json, key));

    snprintf(out, size, "%s", value ? value : "");
}

static bool get_bool(const cJSON *json, const char *key)
{
    return cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(json, key));
}

/* Returns NAN if missing or null */
static double get_number(const cJSON *json, const char *key)
{
    const cJSON *item = cJSON_GetObjectItemCaseSensitive(json, key);

    return cJSON_IsNumber(item) ? item->valuedouble : NAN;
}

static void handle_system(hub_state_t *state, const cJSON *json)
{
    hub_system_t *sys = &state->system;
    const cJSON *wifi = cJSON_GetObjectItemCaseSensitive(json, "wifi");
    double uptime = get_number(json, "uptime_s");

    sys->valid = true;
    get_string(json, "ip", sys->ip, sizeof(sys->ip));
    sys->wifi_connected = get_bool(wifi, "connected");
    get_string(wifi, "ssid", sys->wifi_ssid, sizeof(sys->wifi_ssid));
    sys->cpu_temp = get_number(json, "cpu_temp");
    sys->cpu_load = get_number(json, "cpu_load");
    sys->ram_used_percent = get_number(json, "ram_used_percent");
    sys->ram_total_mb = get_number(json, "ram_total_mb");
    sys->uptime_s = isnan(uptime) ? 0 : (long)uptime;
}

static bool handle_sensor(hub_state_t *state, const cJSON *json)
{
    char id[HUB_ID_SIZE];
    get_string(json, "id", id, sizeof(id));

    size_t i = 0;
    while (i < state->sensor_count && strcmp(state->sensors[i].id, id) != 0)
        i++;
    if (i == HUB_MAX_SENSORS)
        return false;
    if (i == state->sensor_count)
        state->sensor_count++;

    hub_sensor_t *sensor = &state->sensors[i];
    const cJSON *values = cJSON_GetObjectItemCaseSensitive(json, "values");
    double ts = get_number(json, "ts");

    memcpy(sensor->id, id, sizeof(id));
    get_string(json, "name", sensor->name, sizeof(sensor->name));
    sensor->online = get_bool(json, "online");
    sensor->ts = isnan(ts) ? 0 : (int64_t)ts;
    sensor->temperature = get_number(values, "temperature");
    sensor->humidity = get_number(values, "humidity");
    sensor->pressure = get_number(values, "pressure");

    return true;
}

static size_t find_device(const hub_state_t *state, const char *id)
{
    size_t i = 0;
    while (i < state->device_count && strcmp(state->devices[i].id, id) != 0)
        i++;

    return i;
}

static bool handle_device(hub_state_t *state, const cJSON *json)
{
    char id[HUB_ID_SIZE];
    get_string(json, "id", id, sizeof(id));

    size_t i = find_device(state, id);
    if (i == HUB_MAX_DEVICES)
        return false;
    if (i == state->device_count)
        state->device_count++;

    hub_device_t *device = &state->devices[i];
    const cJSON *values = cJSON_GetObjectItemCaseSensitive(json, "values");

    memcpy(device->id, id, sizeof(id));
    get_string(json, "name", device->name, sizeof(device->name));
    device->online = get_bool(json, "online");
    device->controllable = get_bool(json, "controllable");
    device->state_known = cJSON_IsBool(cJSON_GetObjectItemCaseSensitive(json, "on"));
    device->on = get_bool(json, "on");
    device->power = get_number(values, "power");
    device->voltage = get_number(values, "voltage");
    device->current = get_number(values, "current");

    return true;
}

static bool handle_device_removed(hub_state_t *state, const cJSON *json)
{
    char id[HUB_ID_SIZE];
    get_string(json, "id", id, sizeof(id));

    size_t i = find_device(state, id);
    if (i == state->device_count)
        return false;

    state->device_count--;
    memmove(&state->devices[i], &state->devices[i + 1],
            (state->device_count - i) * sizeof(state->devices[0]));

    return true;
}

static void handle_result(hub_client_t *client, const cJSON *json)
{
    /* Only the history requests have a number */
    double req = get_number(json, "req");
    history_request_t *request = NULL;
    for (size_t i = 0; i < HUB_MAX_SENSORS; i++) {
        if (client->history_requests[i].req != 0 && client->history_requests[i].req == req)
            request = &client->history_requests[i];
    }
    if (request)
        request->req = 0;

    if (!get_bool(json, "ok")) {
        char error[128];
        get_string(json, "error", error, sizeof(error));
        fprintf(stderr, "Command refused by the hub: %s\n", error);
        return;
    }

    if (!request || !client->history_cb)
        return;

    const cJSON *items = cJSON_GetObjectItemCaseSensitive(json, "readings");
    size_t count = 0;
    hub_reading_t *readings = calloc(cJSON_GetArraySize(items) + 1, sizeof(*readings));
    if (!readings)
        return;

    const cJSON *item;
    cJSON_ArrayForEach(item, items)
    {
        const cJSON *values = cJSON_GetObjectItemCaseSensitive(item, "values");
        double ts = get_number(item, "ts");
        if (isnan(ts))
            continue;

        readings[count++] = (hub_reading_t){
            .ts = (int64_t)ts,
            .temperature = get_number(values, "temperature"),
            .humidity = get_number(values, "humidity"),
            .pressure = get_number(values, "pressure"),
        };
    }

    /* Copied, as the callback can make a new request */
    char sensor_id[HUB_ID_SIZE];
    memcpy(sensor_id, request->sensor_id, sizeof(sensor_id));
    client->history_cb(sensor_id, readings, count, client->history_user_data);
    free(readings);
}

/* Returns true if the state changed */
static bool handle_line(hub_client_t *client, const char *line)
{
    hub_state_t *state = &client->state;
    bool changed = false;

    cJSON *json = cJSON_Parse(line);
    const char *type = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(json, "type"));

    if (!type) {
        fprintf(stderr, "Invalid message from the hub\n");
    } else if (strcmp(type, "sensor") == 0) {
        changed = handle_sensor(state, json);
    } else if (strcmp(type, "device") == 0) {
        changed = handle_device(state, json);
    } else if (strcmp(type, "device_removed") == 0) {
        changed = handle_device_removed(state, json);
    } else if (strcmp(type, "system") == 0) {
        handle_system(state, json);
        changed = true;
    } else if (strcmp(type, "ready") == 0) {
        state->ready = true;
        changed = true;
    } else if (strcmp(type, "result") == 0) {
        handle_result(client, json);
    }

    cJSON_Delete(json);
    return changed;
}

/* ================== Connection ================== */

/* Returns true if the state changed */
static bool hub_disconnect(hub_client_t *client)
{
    bool was_ready = client->state.ready;

    if (client->fd >= 0)
        close(client->fd);
    client->fd = -1;
    client->len = 0;
    client->retry_at_ms = monotonic_ms() + RECONNECT_DELAY_MS;
    memset(&client->state, 0, sizeof(client->state));
    memset(client->history_requests, 0, sizeof(client->history_requests));

    if (was_ready)
        fprintf(stderr, "Connection to the hub lost\n");

    return was_ready;
}

static int hub_send(hub_client_t *client, const char *line)
{
    size_t len = strlen(line);

    /* Commands are short: if one doesn't fit in the socket buffer, the hub is stuck */
    if (client->fd < 0 || send(client->fd, line, len, MSG_NOSIGNAL | MSG_DONTWAIT) != (ssize_t)len)
        return -1;

    return 0;
}

static int hub_connect(hub_client_t *client)
{
    client->fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (client->fd < 0)
        return -1;

    if (connect(client->fd, (struct sockaddr *)&client->addr, sizeof(client->addr)) != 0)
        return -1;

    return hub_send(client, "{\"cmd\":\"subscribe\"}\n");
}

/* Handle the complete lines of the buffer. Returns true if the state changed. */
static bool handle_buffer(hub_client_t *client)
{
    bool changed = false;
    char *start = client->buf;
    char *end = client->buf + client->len;
    char *newline;

    while ((newline = memchr(start, '\n', end - start))) {
        *newline = '\0';
        changed |= handle_line(client, start);
        start = newline + 1;
    }

    client->len = end - start;
    memmove(client->buf, start, client->len);

    return changed;
}

/* Read what is available. Returns -1 if the connection has to be closed. */
static int hub_receive(hub_client_t *client)
{
    if (client->size - client->len < READ_SIZE) {
        size_t size = client->size + READ_SIZE;
        char *buf = size <= MAX_LINE_SIZE ? realloc(client->buf, size) : NULL;
        if (!buf)
            return -1;
        client->buf = buf;
        client->size = size;
    }

    ssize_t len =
        recv(client->fd, client->buf + client->len, client->size - client->len, MSG_DONTWAIT);
    if (len < 0 && (errno == EINTR || errno == EAGAIN))
        return 0;
    if (len <= 0)
        return -1;

    client->len += len;
    return 0;
}

/* ================== API ================== */

hub_client_t *hub_client_create(const char *path)
{
    hub_client_t *client = calloc(1, sizeof(*client));
    if (!client)
        return NULL;

    if (!path)
        path = HUB_SOCKET_PATH;
    if (strlen(path) >= sizeof(client->addr.sun_path)) {
        fprintf(stderr, "Hub socket path too long\n");
        free(client);
        return NULL;
    }

    client->addr.sun_family = AF_UNIX;
    memcpy(client->addr.sun_path, path, strlen(path) + 1);
    client->fd = -1;

    return client;
}

void hub_client_destroy(hub_client_t *client)
{
    if (!client)
        return;

    if (client->fd >= 0)
        close(client->fd);
    free(client->buf);
    free(client);
}

bool hub_client_poll(hub_client_t *client, int timeout_ms)
{
    int64_t end = monotonic_ms() + timeout_ms;
    bool changed = false;

    while (1) {
        int64_t now = monotonic_ms();
        if (client->fd < 0 && now >= client->retry_at_ms && hub_connect(client) != 0)
            hub_disconnect(client);

        /* Once something changed, only handle what was already received */
        int64_t wait = changed || end <= now ? 0 : end - now;
        if (client->fd < 0 && wait > client->retry_at_ms - now)
            wait = client->retry_at_ms > now ? client->retry_at_ms - now : 0;

        /* A negative fd is ignored by poll(), which then only waits */
        struct pollfd pfd = {.fd = client->fd, .events = POLLIN};
        int ret = poll(&pfd, 1, (int)wait);

        if (ret > 0) {
            if (hub_receive(client) != 0)
                changed |= hub_disconnect(client);
            else
                changed |= handle_buffer(client);
        } else if (changed || ret < 0 || monotonic_ms() >= end) {
            /* Nothing left, interrupted by a signal, or timeout */
            return changed;
        }
    }
}

const hub_state_t *hub_client_state(const hub_client_t *client) { return &client->state; }

/* Send a command, and free it */
static int send_command(hub_client_t *client, cJSON *json)
{
    int ret = -1;
    char *line = cJSON_PrintUnformatted(json);
    cJSON_Delete(json);

    if (line) {
        /* The terminating NUL is replaced by the delimiter */
        size_t len = strlen(line);
        char *message = malloc(len + 2);
        if (message) {
            memcpy(message, line, len);
            memcpy(message + len, "\n", 2);
            ret = hub_send(client, message);
            free(message);
        }
        cJSON_free(line);
    }

    return ret;
}

int hub_client_set_device(hub_client_t *client, const char *id, bool on)
{
    cJSON *json = cJSON_CreateObject();

    cJSON_AddStringToObject(json, "cmd", "set");
    cJSON_AddStringToObject(json, "device", id);
    cJSON_AddBoolToObject(json, "on", on);

    return send_command(client, json);
}

void hub_client_set_history_cb(hub_client_t *client, hub_history_cb_t cb, void *user_data)
{
    client->history_cb = cb;
    client->history_user_data = user_data;
}

int hub_client_request_history(hub_client_t *client, const char *sensor_id, int64_t since,
                               int max_points)
{
    /* A new request replaces the previous one of the same sensor */
    history_request_t *request = NULL;
    for (size_t i = 0; i < HUB_MAX_SENSORS; i++) {
        history_request_t *r = &client->history_requests[i];
        if (r->req != 0 && strcmp(r->sensor_id, sensor_id) == 0) {
            request = r;
            break;
        }
        if (r->req == 0 && !request)
            request = r;
    }
    if (!request)
        return -1;

    int req = client->last_req % INT_MAX + 1;
    cJSON *json = cJSON_CreateObject();

    cJSON_AddStringToObject(json, "cmd", "history");
    cJSON_AddStringToObject(json, "sensor", sensor_id);
    cJSON_AddNumberToObject(json, "since", (double)since);
    cJSON_AddNumberToObject(json, "max_points", max_points);
    cJSON_AddNumberToObject(json, "req", req);

    if (send_command(client, json) != 0)
        return -1;

    client->last_req = req;
    request->req = req;
    snprintf(request->sensor_id, sizeof(request->sensor_id), "%s", sensor_id);

    return 0;
}
