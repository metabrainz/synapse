// Runs openapi-typescript with one change: a schema that is just {"type": "object"},
// such as an event payload or a channel config, becomes `object` instead of
// `Record<string, never>`, so callers can narrow it to a concrete type.
const fs = require("node:fs");
const path = require("node:path");
const ts = require("typescript");
const { default: openapiTS, astToString, COMMENT_HEADER } = require("openapi-typescript");

const [input, output] = process.argv.slice(2);

openapiTS(new URL(`file://${path.resolve(input)}`), {
  transform(schema) {
    if (schema.type === "object" && !schema.properties && schema.additionalProperties === undefined) {
      return ts.factory.createKeywordTypeNode(ts.SyntaxKind.ObjectKeyword);
    }
    return undefined;
  },
}).then((ast) => fs.writeFileSync(output, COMMENT_HEADER + astToString(ast)));
