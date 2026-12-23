package adminhttp

// The document of GET /v1/metrics (A6; R7.1, R10.1 to R10.3). Port of collect and shape of src/p18/adapters/observability.py.
//
// One JSON object that joins what the core reports in its status (role, term, indexes, the state of each zone, the lag of each follower,
// the time of the recovery) with what the runtime and the DNS server count (queries by RCODE and the share answered with authority, the
// queues, the drops). shape makes it from those two and is pure. The fields:
//
//	schema, node, time_ms        the version of this document, the node, and its wall clock
//	role, term, leader, regime   the state of the node (DS-02); starting is true until it has been fresh once
//	commit_index, last_index, last_applied, log_base, last_snapshot   where the log and the state are
//	recovery_ms                  from starting to the first time the node was fresh; null until then
//	replication                  on the leader, for each follower, match_index and lag_entries
//	zones                        for each zone, the state of DS-02 4.5
//	queries                      answered, by_rcode (name to count), aa, aa_share, udp, tcp, shed
//	operations                   operations applied on this node, by outcome code, and the requests it answered, by status
//	runtime                      queues now and their bounds, frames dropped, send errors
//	disk                         flushes and replaces with their time, when the node's files are metered
//
// Counts are since the process started (a restarted node starts again at zero; boot_ms tells which process).

import (
	"slices"
	"strconv"
	"strings"
)

const metricsSchema = 1

var rcodeNames = map[int64]string{0: "NOERROR", 1: "FORMERR", 2: "SERVFAIL", 3: "NXDOMAIN", 4: "NOTIMP", 5: "REFUSED"}

// collect is the metrics document of a running node at the wall time wallMs, or nil if the node did not answer its status.
func collect(n Node, wallMs int64) map[string]any {
	status, err := readStatus(n)
	if err != nil {
		return nil
	}
	stats := n.Stats()
	if stopped := status["stopped"]; stopped != nil { // the node has stopped: no core to read, but what the process still knows says why
		return map[string]any{"schema": int64(metricsSchema), "node": status["node"], "time_ms": wallMs, "boot_ms": stats["boot_ms"], "role": nil,
			"regime": status["regime"], "stopped": stopped, "dns": numberedRcodes(orEmpty(stats, "dns")), "queues": orEmpty(stats, "queues"),
			"admin_http": orEmpty(stats, "admin_http")}
	}
	return shape(status, stats, wallMs)
}

// numberedRcodes is the stats of the DNS server with the RCODEs keyed by number, as Python's front end keys them: json then sorts them as
// numbers (9 before 15), where the decimal keys of the Go server would sort as text. Anything else is left as it is.
func numberedRcodes(value any) any {
	stats, ok := value.(map[string]any)
	if !ok {
		return value
	}
	rcodes, ok := stats["rcodes"].(map[string]any)
	if !ok {
		return value
	}
	numbered := make(map[int64]any, len(rcodes))
	for key, count := range rcodes {
		code, err := strconv.ParseInt(key, 10, 64)
		if err != nil || strconv.FormatInt(code, 10) != key {
			return value
		}
		numbered[code] = count
	}
	out := make(map[string]any, len(stats))
	for key, item := range stats {
		out[key] = item
	}
	out["rcodes"] = numbered
	return out
}

// orEmpty is the value of key in m, or an empty map when m has no such key (Python's get(key, {})).
func orEmpty(m map[string]any, key string) any {
	if value, ok := m[key]; ok {
		return value
	}
	return map[string]any{}
}

func mapOf(value any) map[string]any {
	out, _ := value.(map[string]any)
	if out == nil {
		return map[string]any{}
	}
	return out
}

// orZero is a value of a map, or 0 when there is none (Python's get(key, 0)).
func orZero(m map[string]any, key string) any {
	if value, ok := m[key]; ok {
		return value
	}
	return int64(0)
}

// integer is a count as a number, whatever integer type the counter keeps it in.
func integer(value any) int64 {
	switch v := value.(type) {
	case int:
		return int64(v)
	case int64:
		return v
	case int32:
		return int64(v)
	case uint64:
		return int64(v)
	case uint32:
		return int64(v)
	case float64:
		return int64(v)
	}
	return 0
}

// round4 is Python's round(x, 4): the value correctly rounded to four decimals, ties to even.
func round4(x float64) float64 {
	rounded, _ := strconv.ParseFloat(strconv.FormatFloat(x, 'f', 4, 64), 64)
	return rounded
}

// shape is the metrics document from the status of the core and the stats of the runtime. Pure.
func shape(status, stats map[string]any, wallMs int64) map[string]any {
	dnsStats := mapOf(stats["dns"])
	rcodes := mapOf(dnsStats["rcodes"])
	byRcode := map[string]any{}
	answered := int64(0)
	codes := make([]string, 0, len(rcodes))
	for code := range rcodes {
		codes = append(codes, code)
	}
	slices.Sort(codes)
	for _, code := range codes {
		number, _ := strconv.ParseInt(code, 10, 64)
		name, known := rcodeNames[number]
		if !known {
			name = "RCODE" + strconv.FormatInt(number, 10)
		}
		byRcode[name] = rcodes[code]
		answered += integer(rcodes[code])
	}
	aa := orZero(dnsStats, "aa_answers")
	var aaShare any
	if answered != 0 {
		aaShare = round4(float64(integer(aa)) / float64(answered))
	}
	counters := mapOf(status["counters"])
	appliedByCode, repliedByStatus := map[string]any{}, map[string]any{}
	for name, count := range counters {
		if code, found := strings.CutPrefix(name, "operation,code="); found {
			appliedByCode[code] = count
		}
		if rest, found := strings.CutPrefix(name, "admin_reply,"); found {
			replied := "null" // Python keys the count by None when the name has no status, and json writes that key as null
			for _, part := range strings.Split(rest, ",") {
				if key, value, ok := strings.Cut(part, "="); ok && key == "status" {
					replied = value
				}
			}
			repliedByStatus[replied] = integer(repliedByStatus[replied]) + integer(count)
		}
	}
	shed := int64(0) // queries turned away: a full UDP queue, TCP connections refused in all and by address
	for _, key := range []string{"udp_queue_full", "tcp_rejected", "tcp_refused_per_address"} {
		shed += integer(orZero(dnsStats, key))
	}
	out := map[string]any{
		"schema": int64(metricsSchema), "node": status["node"], "time_ms": wallMs, "boot_ms": stats["boot_ms"],
		"role": status["role"], "term": status["term"], "leader": status["leader"], "regime": status["regime"], "starting": status["starting"],
		"commit_index": status["commit_index"], "last_index": status["last_index"], "last_applied": status["last_applied"],
		"log_base": orZero(status, "base"), "last_snapshot": orZero(status, "last_snapshot"), "recovery_ms": status["recovery_ms"],
		"replication": orEmpty(status, "replication"), "zones": orEmpty(status, "zone_states"),
		"queries": map[string]any{"answered": answered, "by_rcode": byRcode, "aa": aa, "aa_share": aaShare,
			"udp": orZero(dnsStats, "udp_received"), "tcp": orZero(dnsStats, "tcp_queries"), "shed": shed},
		"operations": map[string]any{"applied_by_code": appliedByCode, "answered_by_status": repliedByStatus},
		"runtime": map[string]any{"queues": orEmpty(stats, "queues"), "inbox_dropped": orZero(stats, "inbox_dropped"),
			"inbox_high_water": orZero(stats, "inbox_high_water"), "outbound_dropped": orZero(stats, "outbound_dropped"),
			"send_errors": orZero(stats, "send_errors"), "admin_rate_limited": orZero(stats, "admin_rate_limited")},
	}
	if disk, ok := stats["disk"]; ok {
		out["disk"] = disk
	}
	return out
}
