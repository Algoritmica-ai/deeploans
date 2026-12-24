"""Render the local demo results as a self-contained, interactive HTML report."""
from pathlib import Path
import json

BASE = Path(__file__).resolve().parent

def build_report():
    payload = (BASE / 'output' / 'demo_data.json').read_text(encoding='utf-8')
    json.loads(payload)
    template = (BASE / 'report_template.html').read_text(encoding='utf-8')
    payload = payload.replace('<', '\\u003c').replace('>', '\\u003e').replace('&', '\\u0026')
    destination = BASE / 'index.html'
    destination.write_text(template.replace('__DEMO_DATA__', payload), encoding='utf-8')
    print(f'Report: {destination}')
    return destination

if __name__ == '__main__':
    build_report()
