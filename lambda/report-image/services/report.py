import json

def build_html_report(meta: dict, summary_urls: dict,
                      alert_items: list[dict] | None = None) -> str:
    lines = [
      "<!doctype html><html><head><meta charset='utf-8'><title>Sensor Report</title></head><body>",
      "<h2>Sensor Report</h2>",
      "<h3>Meta</h3>",
      f"<pre>{json.dumps(meta, ensure_ascii=False, indent=2)}</pre>",
    ]
    if summary_urls:
        lines.append("<h3>Summary Charts</h3><ul>")
        for stype, url in summary_urls.items():
            lines.append(f"<li>{stype}: <a href='{url}' target='_blank'>{url}</a><br>"
                         f"<img src='{url}' style='max-width:900px'></li>")
        lines.append("</ul>")
    if alert_items:
        lines.append("<h3>Alert Charts</h3><ul>")
        for a in alert_items:
            cap = f"{a['sensorType']}:{a['sensorId']} @ {a['alertAtKst']} (KST) — zone:{a['zone']}"
            url = a.get("imageUrl")
            if url:
                lines.append(f"<li>{cap}<br><a href='{url}' target='_blank'>{url}</a><br>"
                             f"<img src='{url}' style='max-width:900px'></li>")
            else:
                lines.append(f"<li>{cap} — (no data)</li>")
        lines.append("</ul>")
    lines.append("</body></html>")
    return "\n".join(lines)
