#!/usr/bin/env python3
"""Inline src/bridge.py into template.src.yaml and write template.yaml.

Every line whose stripped text is __BRIDGE_PY__ is replaced by src/bridge.py,
each line prefixed with that placeholder line's indentation (blank lines stay
blank). One placeholder per Lambda function.

  render.py          write template.yaml
  render.py --check  exit 1 if template.yaml differs from a fresh render

Exit 2: no placeholder. Exit 3: the rendered template exceeds 51,200 bytes, the
CloudFormation limit for a template passed inline (--template-body / deploy
without --s3-bucket).
"""
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
PLACEHOLDER = "__BRIDGE_PY__"
TEMPLATE_BODY_LIMIT = 51200


def render(root=ROOT):
    source = (root / "template.src.yaml").read_text(encoding="utf-8").splitlines(keepends=True)
    code = (root / "src" / "bridge.py").read_text(encoding="utf-8").splitlines()
    out, found = [], 0
    for line in source:
        if line.strip() == PLACEHOLDER:
            found += 1
            indent = line[: len(line) - len(line.lstrip())]
            out.extend((indent + c if c.strip() else "") + "\n" for c in code)
        else:
            out.append(line)
    if found == 0:
        print("template.src.yaml has no %s line" % PLACEHOLDER, file=sys.stderr)
        sys.exit(2)
    rendered = "".join(out).encode("utf-8")
    if len(rendered) > TEMPLATE_BODY_LIMIT:
        print("template.yaml would be %d bytes; the inline limit is %d" % (len(rendered), TEMPLATE_BODY_LIMIT), file=sys.stderr)
        sys.exit(3)
    return rendered


def main(argv):
    root = pathlib.Path(argv[argv.index("--root") + 1]) if "--root" in argv else ROOT
    rendered = render(root)
    target = root / "template.yaml"
    if "--check" in argv:
        if not target.exists() or target.read_bytes() != rendered:
            print("template.yaml is stale; run scripts/render.py", file=sys.stderr)
            return 1
        return 0
    target.write_bytes(rendered)
    print("wrote %s (%d bytes)" % (target.name, len(rendered)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
