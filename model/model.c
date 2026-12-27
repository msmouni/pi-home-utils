#include "model.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Escape '"' and '\' so that any SSID can be embedded in a JSON string.
 * out must hold twice the size of the source array. */
static void escape_string(const char *in, char *out, size_t size)
{
    size_t n = 0;

    for (; *in && n + 2 < size; in++) {
        if (*in == '"' || *in == '\\')
            out[n++] = '\\';
        out[n++] = *in;
    }
    out[n] = '\0';
}

/* Read a (possibly empty) JSON string body up to its closing quote, truncating it to size.
 * Returns the position after the closing quote, or NULL if the string is not terminated. */
static const char *read_string(const char *p, char *out, size_t size)
{
    size_t n = 0;

    while (*p && *p != '"') {
        if (*p == '\\' && (p[1] == '"' || p[1] == '\\'))
            p++;
        if (n + 1 < size)
            out[n++] = *p;
        p++;
    }
    out[n] = '\0';

    return *p == '"' ? p + 1 : NULL;
}

int display_model_to_json(const display_model_t *m, char *buf, size_t size)
{
    char ssid[2 * DISPLAY_WIFI_SSID_LEN];
    char ip[2 * DISPLAY_MAX_IP_LEN];

    escape_string(m->wifi_ssid, ssid, sizeof(ssid));
    escape_string(m->ip, ip, sizeof(ip));

    return snprintf(buf, size,
                    "{"
                    "\"version\":%d,"
                    "\"timestamp\":%ld,"
                    "\"wifi_connected\":%d,"
                    "\"wifi_ssid\":\"%s\","
                    "\"ip\":\"%s\","
                    "\"cpu_temp\":%d,"
                    "\"cpu_load\":%d,"
                    "\"ram_total\":%ld,"
                    "\"ram_usage_pr\":%d,"
                    "\"uptime\":%ld,"
                    "\"has_bmp280\":%d,"
                    "\"bmp280_temp\":%.2f,"
                    "\"bmp280_press\":%.2f,"
                    "\"has_htu21d\":%d,"
                    "\"htu21d_temp\":%.2f,"
                    "\"htu21d_hum\":%.2f"
                    "}",
                    DISPLAY_MODEL_VERSION, (long)m->timestamp, m->wifi_connected, ssid, ip,
                    m->cpu_temp, m->cpu_load, m->ram_total, m->ram_usage_pr, m->uptime,
                    m->has_bmp280, m->bmp280_temperature, m->bmp280_pressure, m->has_htu21d,
                    m->htu21d_temperature, m->htu21d_humidity);
}

/* Fields must appear in the exact order written by display_model_to_json().
 * On failure -1 is returned and m is left untouched. */
int display_model_from_json(const char *json, display_model_t *m)
{
    static const char ip_key[] = ",\"ip\":\"";

    if (!json || !m)
        return -1;

    display_model_t tmp = {0};
    int wifi;
    int has_bmp280, has_htu21d;
    long timestamp;
    int pos = 0;

    /* %n is only stored if everything before it matched */
    int ret = sscanf(json,
                     "{"
                     "\"version\":%*d,"
                     "\"timestamp\":%ld,"
                     "\"wifi_connected\":%d,"
                     "\"wifi_ssid\":\"%n",
                     &timestamp, &wifi, &pos);
    if (ret != 2 || pos == 0)
        return -1;

    /* Strings are read by hand: sscanf's %[ cannot match an empty string */
    const char *p = read_string(json + pos, tmp.wifi_ssid, sizeof(tmp.wifi_ssid));
    if (!p || strncmp(p, ip_key, sizeof(ip_key) - 1) != 0)
        return -1;

    p = read_string(p + sizeof(ip_key) - 1, tmp.ip, sizeof(tmp.ip));
    if (!p)
        return -1;

    pos = 0;
    ret = sscanf(p,
                 ",\"cpu_temp\":%d,"
                 "\"cpu_load\":%d,"
                 "\"ram_total\":%ld,"
                 "\"ram_usage_pr\":%d,"
                 "\"uptime\":%ld,"
                 "\"has_bmp280\":%d,"
                 "\"bmp280_temp\":%f,"
                 "\"bmp280_press\":%f,"
                 "\"has_htu21d\":%d,"
                 "\"htu21d_temp\":%f,"
                 "\"htu21d_hum\":%f"
                 "}%n",
                 &tmp.cpu_temp, &tmp.cpu_load, &tmp.ram_total, &tmp.ram_usage_pr, &tmp.uptime,
                 &has_bmp280, &tmp.bmp280_temperature, &tmp.bmp280_pressure, &has_htu21d,
                 &tmp.htu21d_temperature, &tmp.htu21d_humidity, &pos);
    if (ret != 11 || pos == 0)
        return -1;

    tmp.timestamp = (time_t)timestamp;
    tmp.wifi_connected = wifi != 0;
    tmp.has_bmp280 = has_bmp280 != 0;
    tmp.has_htu21d = has_htu21d != 0;
    *m = tmp;

    return 0;
}
