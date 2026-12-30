#include "sampling_ctrl.h"
#include <string.h>

enum {
    P_WAIT_SOF = 0,
    P_READ_TYPE,
    P_READ_LEN_L,
    P_READ_LEN_H,
    P_READ_PAYLOAD,
    P_READ_XOR,
    P_WAIT_EOF
};

void stm32_sampling_ctrl_init(stm32_sampling_ctrl_t *ctrl, const char *node_id,
                              uint32_t epoch, uint32_t initial_period_ms)
{
    memset(ctrl, 0, sizeof(*ctrl));
    if (node_id) {
        strncpy(ctrl->node_id, node_id, sizeof(ctrl->node_id) - 1u);
    }
    ctrl->epoch = epoch ? epoch : 1u;
    ctrl->min_period_ms = STM32_MIN_PERIOD_MS;
    ctrl->max_period_ms = STM32_MAX_PERIOD_MS;
    if (initial_period_ms < ctrl->min_period_ms) initial_period_ms = ctrl->min_period_ms;
    if (initial_period_ms > ctrl->max_period_ms) initial_period_ms = ctrl->max_period_ms;
    ctrl->current_period_ms = initial_period_ms;
}

void stm32_frame_parser_init(stm32_frame_parser_t *parser)
{
    memset(parser, 0, sizeof(*parser));
    parser->state = P_WAIT_SOF;
}

bool stm32_frame_parser_feed(stm32_frame_parser_t *p, uint8_t b)
{
    switch (p->state) {
        case P_WAIT_SOF:
            if (b == STM32_UART_SOF) {
                p->state = P_READ_TYPE;
                p->xor_acc = 0;
                p->received = 0;
            }
            return false;
        case P_READ_TYPE:
            p->frame_type = b;
            p->xor_acc ^= b;
            p->state = P_READ_LEN_L;
            return false;
        case P_READ_LEN_L:
            p->expected_len = b;
            p->xor_acc ^= b;
            p->state = P_READ_LEN_H;
            return false;
        case P_READ_LEN_H:
            p->expected_len |= (uint16_t)((uint16_t)b << 8);
            p->xor_acc ^= b;
            if (p->expected_len == 0 || p->expected_len > STM32_UART_MAX_PAYLOAD) {
                p->framing_errors++;
                p->state = P_WAIT_SOF;
            } else {
                p->state = P_READ_PAYLOAD;
            }
            return false;
        case P_READ_PAYLOAD:
            p->payload[p->received++] = b;
            p->xor_acc ^= b;
            if (p->received >= p->expected_len) {
                p->state = P_READ_XOR;
            }
            return false;
        case P_READ_XOR:
            if (b != p->xor_acc) {
                p->xor_errors++;
                p->state = P_WAIT_SOF;
            } else {
                p->state = P_WAIT_EOF;
            }
            return false;
        case P_WAIT_EOF:
            p->state = P_WAIT_SOF;
            if (b == STM32_UART_EOF) {
                return true;
            }
            p->framing_errors++;
            return false;
        default:
            p->state = P_WAIT_SOF;
            return false;
    }
}

size_t stm32_frame_v2_encode(uint8_t frame_type, const uint8_t *payload, size_t len,
                             uint8_t *out, size_t out_cap)
{
    if (!payload || len == 0 || len > STM32_UART_MAX_PAYLOAD || out_cap < len + 6u) {
        return 0;
    }
    size_t m = 0;
    uint8_t x = 0;
    out[m++] = STM32_UART_SOF;
    out[m++] = frame_type;                  x ^= frame_type;
    out[m++] = (uint8_t)(len & 0xFFu);      x ^= (uint8_t)(len & 0xFFu);
    out[m++] = (uint8_t)((len >> 8) & 0xFFu); x ^= (uint8_t)((len >> 8) & 0xFFu);
    for (size_t i = 0; i < len; ++i) {
        out[m++] = payload[i];
        x ^= payload[i];
    }
    out[m++] = x;
    out[m++] = STM32_UART_EOF;
    return m;
}

/* Minimal RFC 8949 CBOR reader helpers for embedded MCU control command parsing */
static bool cbor_read_uint(const uint8_t *buf, size_t len, size_t *pos, uint8_t *major_out, uint64_t *val_out)
{
    if (*pos >= len) return false;
    uint8_t init = buf[(*pos)++];
    *major_out = (uint8_t)(init >> 5);
    uint8_t ai = (uint8_t)(init & 0x1Fu);
    if (ai < 24u) {
        *val_out = ai;
        return true;
    } else if (ai == 24u) {
        if (*pos + 1u > len) return false;
        *val_out = buf[(*pos)++];
        return true;
    } else if (ai == 25u) {
        if (*pos + 2u > len) return false;
        *val_out = ((uint64_t)buf[*pos] << 8) | buf[*pos + 1u];
        *pos += 2u;
        return true;
    } else if (ai == 26u) {
        if (*pos + 4u > len) return false;
        *val_out = ((uint64_t)buf[*pos] << 24) | ((uint64_t)buf[*pos + 1u] << 16)
                 | ((uint64_t)buf[*pos + 2u] << 8) | buf[*pos + 3u];
        *pos += 4u;
        return true;
    } else if (ai == 27u) {
        if (*pos + 8u > len) return false;
        uint64_t v = 0;
        for (size_t i = 0; i < 8u; ++i) v = (v << 8) | buf[*pos + i];
        *pos += 8u;
        *val_out = v;
        return true;
    }
    return false;
}

static bool cbor_skip_value(const uint8_t *buf, size_t len, size_t *pos)
{
    uint8_t major = 0;
    uint64_t val = 0;
    if (!cbor_read_uint(buf, len, pos, &major, &val)) return false;
    if (major == 0u || major == 1u || major == 7u) return true;
    if (major == 2u || major == 3u) {
        if (*pos + val > len) return false;
        *pos += (size_t)val;
        return true;
    }
    if (major == 4u) {
        for (uint64_t i = 0; i < val; ++i) {
            if (!cbor_skip_value(buf, len, pos)) return false;
        }
        return true;
    }
    if (major == 5u) {
        for (uint64_t i = 0; i < val; ++i) {
            if (!cbor_skip_value(buf, len, pos) || !cbor_skip_value(buf, len, pos)) return false;
        }
        return true;
    }
    return false;
}

bool stm32_cbor_parse_control_cmd(const uint8_t *cbor, size_t len, stm32_control_cmd_t *out)
{
    if (!cbor || !out || len == 0) return false;
    memset(out, 0, sizeof(*out));
    size_t pos = 0;
    uint8_t major = 0;
    uint64_t pairs = 0;
    if (!cbor_read_uint(cbor, len, &pos, &major, &pairs) || major != 5u) {
        return false;
    }
    bool got_cmd_id = false;
    bool got_period = false;
    for (uint64_t i = 0; i < pairs; ++i) {
        uint8_t km = 0;
        uint64_t klen = 0;
        if (!cbor_read_uint(cbor, len, &pos, &km, &klen) || km != 3u || pos + klen > len) {
            return false;
        }
        const char *key = (const char *)&cbor[pos];
        pos += (size_t)klen;

        if (klen == 6u && memcmp(key, "cmd_id", 6u) == 0) {
            uint8_t vm = 0;
            uint64_t vlen = 0;
            if (!cbor_read_uint(cbor, len, &pos, &vm, &vlen) || vm != 3u || pos + vlen > len) return false;
            size_t copy = vlen < sizeof(out->cmd_id) - 1u ? (size_t)vlen : sizeof(out->cmd_id) - 1u;
            memcpy(out->cmd_id, &cbor[pos], copy);
            out->cmd_id[copy] = '\0';
            pos += (size_t)vlen;
            got_cmd_id = true;
        } else if (klen == 16u && memcmp(key, "target_period_ms", 16u) == 0) {
            uint8_t vm = 0;
            uint64_t v = 0;
            if (!cbor_read_uint(cbor, len, &pos, &vm, &v) || vm != 0u) return false;
            out->target_period_ms = (uint32_t)v;
            got_period = true;
        } else if (klen == 6u && memcmp(key, "ttl_ms", 6u) == 0) {
            uint8_t vm = 0;
            uint64_t v = 0;
            if (!cbor_read_uint(cbor, len, &pos, &vm, &v) || vm != 0u) return false;
            out->ttl_ms = (uint32_t)v;
        } else {
            if (!cbor_skip_value(cbor, len, &pos)) return false;
        }
    }
    return got_cmd_id && got_period && out->cmd_id[0] != '\0';
}

stm32_ack_status_t stm32_sampling_apply_cmd(stm32_sampling_ctrl_t *ctrl,
                                            const stm32_control_cmd_t *cmd,
                                            const char **out_reason)
{
    if (out_reason) *out_reason = "";
    if (!ctrl || !cmd || cmd->cmd_id[0] == '\0') {
        if (out_reason) *out_reason = "invalid_cmd";
        return STM32_ACK_REJECTED;
    }
    if (ctrl->last_cmd_id[0] != '\0' && strcmp(ctrl->last_cmd_id, cmd->cmd_id) == 0) {
        ctrl->duplicate_count++;
        return STM32_ACK_DUPLICATE_IGNORED;
    }
    if (cmd->target_period_ms < ctrl->min_period_ms || cmd->target_period_ms > ctrl->max_period_ms) {
        ctrl->rejected_count++;
        if (out_reason) *out_reason = "out_of_hardware_bounds";
        return STM32_ACK_REJECTED;
    }
    ctrl->current_period_ms = cmd->target_period_ms;
    strncpy(ctrl->last_cmd_id, cmd->cmd_id, sizeof(ctrl->last_cmd_id) - 1u);
    ctrl->last_cmd_id[sizeof(ctrl->last_cmd_id) - 1u] = '\0';
    ctrl->applied_count++;
    return STM32_ACK_APPLIED;
}

static size_t emit_head(uint8_t *out, size_t cap, size_t off, uint8_t major, uint64_t val)
{
    if (val < 24u) {
        if (off + 1u > cap) return 0;
        out[off++] = (uint8_t)(major | val);
    } else if (val <= 0xFFu) {
        if (off + 2u > cap) return 0;
        out[off++] = (uint8_t)(major | 24u);
        out[off++] = (uint8_t)val;
    } else if (val <= 0xFFFFu) {
        if (off + 3u > cap) return 0;
        out[off++] = (uint8_t)(major | 25u);
        out[off++] = (uint8_t)(val >> 8);
        out[off++] = (uint8_t)val;
    } else if (val <= 0xFFFFFFFFu) {
        if (off + 5u > cap) return 0;
        out[off++] = (uint8_t)(major | 26u);
        out[off++] = (uint8_t)(val >> 24);
        out[off++] = (uint8_t)(val >> 16);
        out[off++] = (uint8_t)(val >> 8);
        out[off++] = (uint8_t)val;
    } else {
        return 0;
    }
    return off;
}

static size_t emit_tstr(uint8_t *out, size_t cap, size_t off, const char *s)
{
    size_t n = s ? strlen(s) : 0u;
    off = emit_head(out, cap, off, 0x60u, n);
    if (!off || off + n > cap) return 0;
    if (n > 0u) memcpy(&out[off], s, n);
    return off + n;
}

size_t stm32_cbor_encode_control_ack(uint8_t *out, size_t cap,
                                     const stm32_sampling_ctrl_t *ctrl,
                                     const char *cmd_id,
                                     stm32_ack_status_t status,
                                     const char *reason,
                                     uint32_t ack_at_ms)
{
    const char *st_str = "rejected";
    if (status == STM32_ACK_APPLIED) st_str = "applied";
    else if (status == STM32_ACK_DUPLICATE_IGNORED) st_str = "duplicate_ignored";

    size_t off = 0;
    off = emit_head(out, cap, off, 0xA0u, 7u); if (!off) return 0;
    off = emit_tstr(out, cap, off, "v");                   if (!off) return 0;
    off = emit_head(out, cap, off, 0x00u, 1u);             if (!off) return 0;
    off = emit_tstr(out, cap, off, "cmd_id");              if (!off) return 0;
    off = emit_tstr(out, cap, off, cmd_id ? cmd_id : "");  if (!off) return 0;
    off = emit_tstr(out, cap, off, "node_id");             if (!off) return 0;
    off = emit_tstr(out, cap, off, ctrl->node_id);         if (!off) return 0;
    off = emit_tstr(out, cap, off, "status");              if (!off) return 0;
    off = emit_tstr(out, cap, off, st_str);                if (!off) return 0;
    off = emit_tstr(out, cap, off, "effective_period_ms"); if (!off) return 0;
    off = emit_head(out, cap, off, 0x00u, ctrl->current_period_ms); if (!off) return 0;
    off = emit_tstr(out, cap, off, "reason");              if (!off) return 0;
    off = emit_tstr(out, cap, off, reason ? reason : "");  if (!off) return 0;
    off = emit_tstr(out, cap, off, "ack_at_ms");           if (!off) return 0;
    off = emit_head(out, cap, off, 0x00u, ack_at_ms);      if (!off) return 0;
    return off;
}
