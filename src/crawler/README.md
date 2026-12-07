# crawler

context aware schema crawler: maps provider columns to the canonical schema with the configured LLM (or rules, heuristic.py, without one) and stores
the mappings in postgres (`metadata` schema).

- `crawler.py` - everything: CLI, crawling, LLM calls, metadata db
- `ui.py` - optional web UI. every button runs `crawler.py <command>` under the hood
- `static/index.html` - the UI page (plain html/js, no build step, works offline)

```bash
python src/crawler/crawler.py --help
python src/crawler/crawler.py ui
```

user manual: [docs/CRAWLER.md](../../docs/CRAWLER.md)
