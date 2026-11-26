mkdir -p words/operations
cat > words/module.json <<'JSON'
{"name": "words", "version": "0.1.0"}
JSON
cat > words/operations/count.py <<'PY'
from cardo import operation


@operation("words.count", effect="read", graph=None, example={"text": "one two three"})
def count(text: str) -> dict:
    """Count the words in a text.

    :param text: The text to count.
    """
    return {"words": len(text.split())}
PY
cardo check words
cp -R words "$MODS"/
until cardo "$K" status | grep -q '"words.count"'; do sleep 1; done
cardo "$K" op words.count '{"text":"one two three"}'
# → {"result":{"words":3}}
