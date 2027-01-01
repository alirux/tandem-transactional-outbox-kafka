#!/usr/bin/env node
//
// Runs the bucket functions printed in the user guide on every case of the write-side vectors.
//
// Why: a reader copies those functions into a service, and a wrong bucket reports no error
// (docs/write-side-sdks/HLD-write-side-sdks.md section 7.2). The page is the only copy of the code: this script
// takes the blocks out of guide/other-languages.md, compiles or interprets each one, and compares its
// results with schema/write-side/bucket.json. It also checks that the page's table of values holds
// cases of that file.
//
// Each tab of the section "The code" needs an entry in LANGUAGES below: a tab without one fails.
//
// Usage: node tools/check-guide-buckets.mjs
//
// Exits non-zero if a function or the table is wrong. Requires Node 22.18 or later (it runs the
// TypeScript block as it is), rustc, ruby and elixir; it downloads nothing.

import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const PAGE = fileURLToPath(new URL("../guide/other-languages.md", import.meta.url));
const VECTORS = fileURLToPath(new URL("../schema/write-side/bucket.json", import.meta.url));

// How to run each language: the program around the page's function, and the command. Every program reads
// one case per line, "<aggregate id as UTF-8 in hexadecimal> <bucket count>", and prints one bucket per line.
const LANGUAGES = {
  TypeScript: {
    file: "bucket.ts",
    program: (code) => `
import { readFileSync } from "node:fs";
${code}
for (const line of readFileSync(0, "utf8").trim().split("\\n")) {
  const [id, count] = line.split(" ");
  console.log(bucketFor(Buffer.from(id, "hex").toString("utf8"), Number(count)));
}
`,
    run: (run) => run(process.execPath, ["bucket.ts"]),
  },
  Rust: {
    file: "bucket.rs",
    program: (code) => `
${code}
fn main() {
    for line in std::io::stdin().lines() {
        let line = line.unwrap();
        let (id, count) = line.split_once(' ').unwrap();
        let bytes = (0..id.len()).step_by(2).map(|i| u8::from_str_radix(&id[i..i + 2], 16).unwrap()).collect();
        println!("{}", bucket_for(&String::from_utf8(bytes).unwrap(), count.parse().unwrap()));
    }
}
`,
    run: (run) => {
      run("rustc", ["--edition", "2021", "-o", "bucket", "bucket.rs"]);
      return run("./bucket", []);
    },
  },
  Ruby: {
    file: "bucket.rb",
    program: (code) => `
${code}
STDIN.each_line do |line|
  id, count = line.split
  puts bucket_for([id].pack("H*").force_encoding("UTF-8"), count.to_i)
end
`,
    run: (run) => run("ruby", ["bucket.rb"]),
  },
  Elixir: {
    file: "bucket.exs",
    program: (code) => `
defmodule Guide do
${code}
end

for line <- IO.stream(:stdio, :line) do
  [id, count] = String.split(line)
  IO.puts(Guide.bucket_for(Base.decode16!(id, case: :lower), String.to_integer(count)))
end
`,
    run: (run) => run("elixir", ["bucket.exs"]),
  },
};

const failures = [];
const page = readFileSync(PAGE, "utf8");
const cases = JSON.parse(readFileSync(VECTORS, "utf8")).cases;

const blocks = codeBlocks(section("### 3.1 "));
for (const language of Object.keys(LANGUAGES)) {
  if (!blocks.has(language)) {
    failures.push(`${language}: the page has no code block under a tab of this name`);
  }
}
for (const [language, code] of blocks) {
  if (!LANGUAGES[language]) {
    failures.push(`${language}: no entry in LANGUAGES says how to run this tab`);
    continue;
  }
  checkFunction(language, code);
}
checkTable(section("### 3.2 "));

if (failures.length > 0) {
  console.error(failures.map((failure) => `FAILED ${failure}`).join("\n"));
  process.exit(1);
}

/** The text from the heading that starts with `heading` to the next heading outside a code block. */
function section(heading) {
  const lines = page.split("\n");
  const start = lines.findIndex((line) => line.startsWith(heading));
  if (start < 0) {
    throw new Error(`${PAGE} has no heading "${heading}"`);
  }
  // Code blocks are indented under their tab, so a line starting with # is a heading.
  const length = lines.slice(start + 1).findIndex((line) => /^#+ /.test(line));
  return lines.slice(start + 1, length < 0 ? undefined : start + 1 + length);
}

/** The code of each `=== "Language"` tab, without the tab's indentation. */
function codeBlocks(lines) {
  const found = new Map();
  let language = null;
  let code = null;
  for (const line of lines) {
    const tab = line.match(/^=== "(.+)"$/);
    if (tab) {
      language = tab[1];
    } else if (code === null && /^ {4}```\w+$/.test(line)) {
      code = [];
    } else if (code !== null && line === "    ```") {
      if (found.has(language)) {
        throw new Error(`The tab ${language} has more than one code block`);
      }
      found.set(language, code.join("\n"));
      code = null;
    } else if (code !== null) {
      code.push(line.slice(4));
    }
  }
  return found;
}

function checkFunction(language, code) {
  const { file, program, run } = LANGUAGES[language];
  // A directory of its own, also because a failed Elixir run can leave a crash dump where it runs.
  const directory = mkdtempSync(join(tmpdir(), "guide-buckets-"));
  try {
    writeFileSync(join(directory, file), program(code));
    const input = cases
      .map((c) => `${Buffer.from(c.aggregate_id, "utf8").toString("hex")} ${c.bucket_count}\n`)
      .join("");
    const output = run((command, args) =>
      execFileSync(command, args, { cwd: directory, input, encoding: "utf8" }),
    );
    const buckets = output.trim().split("\n");
    const wrong = cases.filter((c, i) => buckets[i] !== String(c.bucket));
    if (buckets.length !== cases.length) {
      failures.push(`${language}: ${buckets.length} results for ${cases.length} cases`);
    }
    for (const c of wrong) {
      failures.push(`${language}: ${c.name}, expected ${c.bucket}, got ${buckets[cases.indexOf(c)]}`);
    }
    if (wrong.length === 0 && buckets.length === cases.length) {
      console.log(`${language}: ${cases.length} cases`);
    }
  } catch (error) {
    failures.push(`${language}: ${error.message}`);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** Every value of the page's table is a case of the vectors, with the same bucket. */
function checkTable(lines) {
  const rows = lines
    .filter((line) => line.startsWith("|"))
    .map((line) => line.split("|").slice(1, -1).map((cell) => cell.trim()));
  const counts = (rows[0] ?? []).slice(1).map((cell) => parseInt(cell, 10));
  const values = rows.slice(2);
  if (counts.length === 0 || values.length === 0) {
    failures.push("Table: the page has no table of values");
    return;
  }
  for (const [id, ...buckets] of values) {
    const aggregateId = id.replaceAll("`", "");
    counts.forEach((count, i) => {
      const found = cases.find((c) => c.aggregate_id === aggregateId && c.bucket_count === count);
      if (!found) {
        failures.push(`Table: ${aggregateId} with ${count} buckets is not a case of the vectors`);
      } else if (buckets[i] !== String(found.bucket)) {
        failures.push(`Table: ${aggregateId} with ${count} buckets, expected ${found.bucket}, got ${buckets[i]}`);
      }
    });
  }
  console.log(`Table: ${values.length * counts.length} values`);
}
