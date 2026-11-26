mkdir -p shout/interfaces
cat > shout/interfaces/shout.json <<'JSON'
{"operations": {"say": {
  "description": "Say a word, loudly.",
  "effect": "read",
  "fences": "none",
  "input": {"kind": "object", "fields": {"word": {"kind": "string"}}, "required": ["word"]},
  "output": {"kind": "object", "fields": {"said": {"kind": "string"}}, "required": ["said"]},
  "examples": [{"args": {"word": "hey"}}]
}}}
JSON
cat > shout/module.json <<'JSON'
{"name": "shout", "version": "0.1.0", "implements": {"shout.say": {"command": {
  "argv": ["/usr/bin/printf", "{{\"said\": \"%s!\"}}", "{word}"],
  "timeout_s": 5
}}}}
JSON
cardo check shout
cp -R shout "$MODS"/
until cardo "$K" status | grep -q '"shout.say"'; do sleep 1; done
cardo "$K" op shout.say '{"word":"hey"}'
# → {"result":{"said":"hey!"}}
