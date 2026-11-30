#!/usr/bin/env bash
# End-to-end validation of rdf-nquads-to-jsonl against a CROW-thesaurus-shaped
# N-Quads sample, including a real Elasticsearch bulk load via esbulk and
# range/copy_to queries. Used by .github/workflows/e2e-elasticsearch.yml.
#
# Usage: scripts/e2e-crow-thesaurus.sh [path-to-binary] [es-url]
#   binary  defaults to ./rdf-nquads-to-jsonl (built by the caller)
#   es-url  defaults to http://localhost:9200
set -euo pipefail

BIN="${1:-./rdf-nquads-to-jsonl}"
ES_URL="${2:-http://localhost:9200}"
INDEX="crow-thesaurus-e2e"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

SAMPLE="testdata/crow-thesaurus-sample.nq"
[ -f "$SAMPLE" ] || { echo "missing $SAMPLE" >&2; exit 1; }

echo "== sorting sample =="
LC_ALL=C sort "$SAMPLE" > "$WORK/sorted.nq"

echo "== generating mapping and config =="
"$BIN" -generate-mapping -copy-to full_text -keyword-lowercase-normalizer < "$WORK/sorted.nq" > "$WORK/mapping.json"
"$BIN" -generate-config -copy-to full_text -keyword-lowercase-normalizer < "$WORK/sorted.nq" > "$WORK/config.json"

echo "== generating JSONL documents =="
"$BIN" -copy-to full_text < "$WORK/sorted.nq" > "$WORK/docs.jsonl"
DOCS=$(wc -l < "$WORK/docs.jsonl" | tr -d ' ')
echo "documents: $DOCS"
[ "$DOCS" -gt 0 ] || { echo "no documents produced" >&2; exit 1; }

echo "== waiting for Elasticsearch at $ES_URL =="
for i in $(seq 1 60); do
  if curl -sf "$ES_URL/_cluster/health?wait_for_status=yellow&timeout=5s" > /dev/null 2>&1; then
    break
  fi
  sleep 5
done
curl -sf "$ES_URL" > /dev/null || { echo "Elasticsearch not reachable at $ES_URL" >&2; exit 1; }

echo "== bulk loading with esbulk =="
ESBULK="${ESBULK:-esbulk}"
"$ESBULK" -server "$ES_URL" -index "$INDEX" -id _id -purge -c "$WORK/config.json" -mapping "$WORK/mapping.json" < "$WORK/docs.jsonl"

curl -sf -X POST "$ES_URL/$INDEX/_refresh" > /dev/null
COUNT=$(curl -sf "$ES_URL/$INDEX/_count" | python3 -c 'import sys,json;print(json.load(sys.stdin)["count"])')
echo "indexed count: $COUNT"
[ "$COUNT" = "$DOCS" ] || { echo "expected $DOCS docs, got $COUNT" >&2; exit 1; }

query() { # query <label> <json>
  local label="$1" body="$2"
  local resp
  resp=$(curl -sf -H 'Content-Type: application/json' "$ES_URL/$INDEX/_search" -d "$body")
  echo "$label -> $(echo "$resp" | python3 -c 'import sys,json;d=json.load(sys.stdin);print(d["hits"]["total"]["value"])') hits"
  echo "$resp"
}

ORDER_FIELD='http://www w3 org/ns/shacl#order'
echo "== range query on former fall-through numeric field ($ORDER_FIELD) =="
RANGE_RESP=$(query "range gte=20" "{\"query\":{\"range\":{\"$ORDER_FIELD\":{\"gte\":20}}}}")
echo "$RANGE_RESP" | python3 -c '
import sys, json
d = json.load(sys.stdin)
hits = d["hits"]["total"]["value"]
assert hits == 1, f"expected 1 hit for order>=20, got {hits}"
'

echo "== match_all =="
query "match_all" '{"query":{"match_all":{}}}' | python3 -c '
import sys, json
d = json.load(sys.stdin)
assert d["hits"]["total"]["value"] >= 1
'

echo "== copy_to catch-all search (full_text) =="
FULL_RESP=$(query "full_text=betonstaal" '{"query":{"match":{"full_text":"betonstaal"}}}')
echo "$FULL_RESP" | python3 -c '
import sys, json
d = json.load(sys.stdin)
hits = d["hits"]["total"]["value"]
assert hits >= 1, f"expected full_text to match betonstaal, got {hits} hits"
'

echo "== date range query on xsd:date field =="
query "date range" '{"query":{"range":{"http://purl org/dc/terms/created":{"gte":"2023-01-01","lte":"2023-12-31"}}}}' | python3 -c '
import sys, json
d = json.load(sys.stdin)
assert d["hits"]["total"]["value"] == 1
'

echo "== boolean term query on xsd:boolean field =="
query "deprecated=true" '{"query":{"term":{"http://www w3 org/2002/07/owl#deprecated":true}}}' | python3 -c '
import sys, json
d = json.load(sys.stdin)
assert d["hits"]["total"]["value"] == 1
'

echo "E2E OK"
