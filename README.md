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

This scraper is useful when:

- 🔍 Investigating **timeouts, retries, or intermittent failures**
- 🚨 Responding to **alerts with limited observability**
- 🧪 Comparing a **healthy pod vs a misbehaving pod**
- 🧠 Determining whether failures originate from **Envoy/Istio vs application code**
- 🔒 Operating in environments with **restricted sidecar access**
- 🧾 Capturing **short-lived or transient metrics**
- 📉 Performing **post-incident or post-mortem analysis**
- 🧑‍💻 Working in clusters where **Envoy metrics are not collected anywhere**

---

## Connecting to the Istio Sidecar (Envoy)

Envoy exposes its admin interface on port **15000 inside the pod**.

### Port-forward (recommended)

```bash
kubectl -n <namespace> port-forward <pod-name> 15000:15000
curl http://localhost:15000/stats/prometheus
```

---

## Prerequisites

- Python 3.9+
- kubectl access to the cluster

---

## Quick Start

```bash
python3 istio-metrics-scraper.py \
  -n my-namespace \
  --preset timeouts \
  -i 60 \
  --outdir ./envoy_pod_stats
```

---

## License

[MIT](https://mit-license.org/)

