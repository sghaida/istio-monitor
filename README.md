# Istio Metrics Scraper

A lightweight Python tool to scrape **Envoy / Istio sidecar metrics** from Kubernetes pods and write them to CSV for **on-demand debugging, incident analysis, and network visibility** when metrics are otherwise unavailable.

---

## Motivation

Debugging network-related issues in Istio-powered Kubernetes environments is often difficult because:

- Envoy sidecar metrics are **not always scraped or retained**
- Metrics may be **missing during incidents**
- Engineers may **not have shell access** to production pods or sidecars
- Existing dashboards may not provide **per-pod or short-lived visibility**
- Issues such as timeouts, retries, resets, or TLS failures require **low-level Envoy insight**

This tool provides a **portable, ad-hoc way to extract Envoy metrics directly from sidecars**, without requiring:

- Changes to cluster-wide monitoring
- Persistent Prometheus scraping
- Custom dashboards
- Elevated access beyond standard `kubectl`

It allows engineers to **capture the real network behavior of Envoy/Istio at the moment a problem occurs** and analyze it offline.

---

## Common Use Cases

- Investigating **timeouts, retries, or intermittent failures**
- Comparing a **healthy pod vs a misbehaving pod**
- Determining whether failures originate from **Envoy/Istio or application code**
- Capturing **short-lived metrics** not stored anywhere
- Debugging environments with **restricted sidecar access**
- Supporting **incident response and post-mortems**

---

## Connecting to the Istio Sidecar (Envoy)

Envoy exposes an admin interface on port **15000 inside each pod**.

### Port-forward (recommended)

```bash
kubectl -n <namespace> port-forward <pod-name> 15000:15000
curl http://localhost:15000/stats/prometheus
```

### Exec into sidecar

```bash
kubectl -n <namespace> exec -it <pod-name> -c istio-proxy -- sh
curl http://127.0.0.1:15000/stats/prometheus
```

Useful endpoints:
- `/stats` – raw Envoy counters
- `/stats/prometheus` – Prometheus format (used by this script)
- `/clusters` – upstream health
- `/config_dump` – applied xDS config

---

## Prerequisites

- Python **3.9+**
- `kubectl` configured for the target cluster
- Python dependencies:

```bash
pip install -r requirements.txt
```

---

## Usage

```bash
python3 istio-metrics-scraper.py [OPTIONS]
```

### Required

- `-n`, `--namespace` – Kubernetes namespace to scan

### Common Options

- `-r`, `--regex` – Regex to filter pod names
- `--preset {basic,timeouts,istio-health}` – Predefined metric sets
- `-m`, `--metrics` – Custom metric list (overrides preset)
- `-i`, `--interval` – Scrape interval in seconds (default: 300)
- `-o`, `--output` – Single combined CSV
- `-d`, `--outdir` – Per-pod CSV directory
- `-w`, `--workers` – Parallel scraping workers (default: 8)
- `--summary-rates` – Print percentage deltas in summary output

---

## Examples

### Per-pod CSVs (timeouts deep dive)

```bash
python3 istio-metrics-scraper.py \
  -n my-namespace \
  --preset timeouts \
  -i 60 \
  --outdir ./envoy_pod_stats
```

### Single combined CSV

```bash
python3 istio-metrics-scraper.py \
  -n my-namespace \
  --preset basic \
  -i 120 \
  -o envoy_all.csv
```

### Custom metrics

```bash
python3 istio-metrics-scraper.py \
  -n my-namespace \
  -m upstream_rq_timeout upstream_rq_retry upstream_rq_retry_success \
  -i 30 \
  -o envoy_custom.csv
```

### scoped to upstream cluster 

* scoped to upstream cluster only eg. `*public-api*`
```bash
python3 istio-metrics-scraper.py \
  -n service-oneview-api \
  -m \
    "cluster.*my-sevice*.*upstream_cx_connect_fail" \
    "cluster.*my-sevice*.*upstream_cx_connect_timeout" \
    "cluster.*my-sevice*.*upstream_cx_total" \
    "cluster.*my-sevice*.*upstream_rq_total" \
    "cluster.*my-sevice*.*upstream_rq_2xx" \
    "cluster.*my-sevice*.*upstream_rq_503" \
    "cluster.*my-sevice*.*upstream_rq_5xx" \
    "cluster.*my-sevice*.*upstream_rq_timeout" \
    http2.rx_reset http2.tx_reset ssl.connection_error \
  --summary-rates \
  -i 30 \
  --outdir ./envoy_pod_stats
```
---

## Metrics Collected & When to Use Them

### Connection Issues
Use when requests fail before reaching the application.

- `upstream_cx_connect_fail` – DNS, port exhaustion, upstream not listening
- `upstream_cx_connect_timeout` – unreachable or slow network
- `upstream_cx_overflow`, `upstream_cx_pool_overflow` – circuit breaker / pool limits
- `upstream_cx_destroy_with_active_rq` – upstream crashes or resets

### Timeouts & Retries
Use when latency spikes or retry storms occur.

- `upstream_rq_timeout` – total request timeout
- `upstream_rq_per_try_timeout` – individual retry timeout
- `upstream_rq_retry`, `upstream_rq_retry_success`
- `upstream_rq_retry_overflow`, `upstream_rq_retry_limit_exceeded`
- `upstream_rq_pending_overflow` – sidecar overload

### Request Errors
Use to separate Envoy vs application failures.

- `upstream_rq_503` – Envoy-generated errors (UF/UC/NR)
- `upstream_rq_5xx` – application errors
- `upstream_rq_cancelled` – client-side aborts
- `upstream_rq_active` – in-flight pressure

### Protocol Resets
Use when connections drop unexpectedly.

- `rx_reset`, `tx_reset`
- `http2.rx_reset`, `http2.tx_reset`

### TLS / mTLS
Use when traffic suddenly fails across pods.

- `ssl.handshake`
- `ssl.connection_error` – cert, SDS, or policy issues

---

## How to Interpret Results

- Compare **bad vs good pods** in the same time window
- Look for **single-pod outliers**
- Sudden deltas often correlate with deploys or node pressure
- Flat counters during incidents may indicate **stale sidecars**

---

## Summary Output

After each scrape, a summary is printed:

```text
[SUMMARY] pods=3 elapsed=60s
  upstream_rq_timeout: total=152 Δ+11 | top Δ: pod-a +8
  upstream_cx_connect_fail: total=91 Δ+0
```

- `total` – since sidecar start
- `Δ` – since previous scrape
- `top Δ` – main contributors

---

## License

[MIT](https://mit-license.org/)

