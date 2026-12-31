"""Compare decisive verdicts with real compilers and interpreters.

Generates small functions in five languages, mutates about half of them at the token level
and asks the producer for a verdict. Every PROVEN is executed on boundary inputs and every
DISPROVEN on its witness. Any disagreement fails, as does accepting source that the real
toolchain rejects. The seeds are pinned, so a run is reproducible. Pass --seed and --count
for exploration.
"""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import itertools
import json
from pathlib import Path
import random
import re
import shutil
import subprocess
import sys
import tempfile

from test_verify_matrix import call

SEEDS = (100, 101)
COUNT = 5000
LANGUAGES = ("c", "go", "python", "rust", "typescript")
TOOLS = {"c": "cc", "go": "go", "rust": "rustc", "typescript": "node"}
I32 = (-2**31, 2**31 - 1)
NUMBERS = ["0", "1", "-1", "2", "3", "5", "-7", "10", "100", "2147483647", "-2147483648",
           "2147483646"]
SMALL = ["0", "1", "2", "3", "5", "-4", "7"]
OPERATORS = ["<", "<=", ">", ">=", "==", "!="]
NEGATED = {"<=": ">", ">=": "<", "==": "!=", "!=": "==", "<": ">=", ">": "<="}
TOKEN = re.compile(r"\n[ ]*|[ ]+|[A-Za-z_0-9]+|<=|>=|==|!=|&&|\|\||.", re.S)
SPLICE = """0 1 2 -1 + - * < > == != ! ( ) ; : ? return else if { } = // # /* 'a' 0x1 01 1.0
    1e3 1u 07 && || not and or === is in ++ -- += , True true int 1_0 ~ elif const let 0b1 .5 1.
    unsigned long""".split() + ["\n", "\n    ", "\n        ", " ", "\\\n", "\t", "\r", "\f",
                               "//c\n", "#c\n", "'''d'''", "\"\"\"d\n\"\"\"", "async "]


class Generator:
    def __init__(self, seed):
        self.r = random.Random(seed)

    def atom(self, names, numbers=NUMBERS):
        a, b = self.r.choice(names), self.r.choice(names + numbers)
        if self.r.random() < .15:
            a, b = b, a
        return f"{a} {self.r.choice(OPERATORS)} {b}"

    def condition(self, lang, names, depth=0, compound=True):
        if not compound:
            return self.atom(names)
        py = lang == "python"
        both, either, no = ("and", "or", "not ") if py else ("&&", "||", "!")
        x = self.r.random()
        if depth < 2 and x < .5:
            op = both if x < .25 else either
            return (f"{self.condition(lang, names, depth + 1)} {op} "
                    f"{self.condition(lang, names, depth + 1)}")
        if depth < 2 and x < .7:
            return f"{no if x < .62 else ''}({self.condition(lang, names, depth + 1)})"
        if py and x < .78:
            return f"{self.atom(names)} {self.r.choice(OPERATORS)} {self.r.choice(names + NUMBERS)}"
        if py and x < .83:
            return f"not {self.r.choice([self.r.choice(names), self.atom(names)])}"
        return self.atom(names)

    def signature(self, lang, name, params, boolean, word=None):
        if lang == "c":
            args = ", ".join(f"{word or 'int'} {p}" for p in params)
            return f"{word or ('bool' if boolean else 'int')} {name}({args})"
        if lang == "python":
            return f"def {name}({', '.join(params)})"
        if lang == "go":
            kind = self.r.choice(["int", "int32"])
            args = ", ".join(f"{p} {kind}" for p in params)
            return f"func {name}({args}) {'bool' if boolean else kind}"
        if lang == "rust":
            args = ", ".join(f"{p}: {word or 'i32'}" for p in params)
            return f"fn {name}({args}) -> {word or ('bool' if boolean else 'i32')}"
        args = ", ".join(f"{p}: number" for p in params)
        return f"function {name}({args}): {'boolean' if boolean else 'number'}"

    def value(self, lang, names, boolean):
        if boolean:
            if self.r.random() < .3:
                return self.r.choice(["True", "False"] if lang == "python" else ["true", "false"])
            return self.condition(lang, names)
        v = self.r.choice(names + NUMBERS)
        if v in names and lang != "go" and self.r.random() < .35:
            v += self.r.choice([" + ", " - "]) + self.r.choice(["1", "2", "7", "2147483647"])
        if self.r.random() < .2:
            if lang in ("c", "typescript"):
                return f"{self.atom(names)} ? {v} : {self.value(lang, names, boolean)}"
            if lang == "python":
                return f"{v} if {self.atom(names)} else {self.value(lang, names, boolean)}"
        return v

    def body(self, lang, params, boolean, indent, depth, slots=None):
        pad, py = "    " * indent, lang == "python"
        end = "" if py else ";"
        names, out = (slots or []) + params, []
        if slots is not None and self.r.random() < .6:
            out.append(f"{pad}{self.r.choice(slots)} = {self.r.choice(names + NUMBERS)}{end}")
        if depth < 3 and self.r.random() < .55:
            test = self.condition(lang, names, 0, boolean or slots is not None)
            falls = slots is not None and self.r.random() < .5
            if falls:
                inner = (f"{pad}    {self.r.choice(slots)} = "
                         f"{self.r.choice(names + NUMBERS)}{end}\n")
            else:
                inner = self.body(lang, params, boolean, indent + 1, depth + 1, slots)
            if py:
                out.append(f"{pad}if {test}:\n{inner.rstrip()}")
            else:
                test = test if lang in ("rust", "go") else f"({test})"
                out.append(f"{pad}if {test} {{\n{inner}{pad}}}")
            if not falls and self.r.random() < .3:
                other = self.body(lang, params, boolean, indent + 1, depth + 1, slots)
                if py:
                    out.append(f"{pad}else:\n{other.rstrip()}")
                else:
                    out[-1] += f" else {{\n{other}{pad}}}"
                return "\n".join(out) + "\n"
            return "\n".join(out) + "\n" + self.body(lang, params, boolean, indent, depth + 1, slots)
        end = "" if lang in ("python", "go") else ";"
        out.append(f"{pad}return {self.value(lang, names, boolean)}{end}")
        return "\n".join(out) + "\n"

    def loop(self, lang, header, params):
        i, up = params[0], self.r.random() < .5
        if lang == "rust":
            header = header.replace(f"({i}:", f"(mut {i}:")
        op = self.r.choice(["<", "<=", "!="] if up else [">", ">=", "!="])
        guard = f"{i} {op} {self.r.choice(params[1:] + SMALL)}"
        sign, step = "+" if up else "-", self.r.choice(["1", "1", "2", "3"])
        update = self.r.choice([f"{i} {sign}= {step}", f"{i} = {i} {sign} {step}"])
        if lang == "python":
            return f"{header}:\n    while {guard}:\n        {update}\n    return {i}\n"
        if lang == "rust":
            return f"{header} {{\n    while {guard} {{ {update}; }}\n    {i}\n}}"
        return f"{header} {{\n    while ({guard}) {{ {update}; }}\n    return {i};\n}}"

    def word(self, lang, header, param):
        op = self.r.choice(["+", "-", "*", "/", "%", "&", "|", "^", "<<", ">>"])
        n = self.r.choice("1 2 3 7 -1 127 128 255 256 -128 -3 15 16 31".split())
        text = f"{param} {op} {n}"
        if lang == "rust" and op in "+-*" and self.r.random() < .5:
            text = f"{param}.wrapping_{ {'+': 'add', '-': 'sub', '*': 'mul'}[op]}({n})"
        return f"{header} {{ return {text}; }}"

    def standard(self, lang, params):
        def leaf():
            return self.r.choice(params + NUMBERS)

        if lang == "rust":
            return f"{params[0]}.clamp({leaf()}, {leaf()})"

        def function():
            return ("Math." if lang == "typescript" else "") + self.r.choice(["min", "max"])

        inner = (f"{function()}({self.r.choice(params)}{self.r.choice(['', '', ' - 1', ' + 3'])}, "
                 f"{leaf()})")
        return self.r.choice([inner, f"{function()}({leaf()}, {inner})",
                              f"{function()}({inner}, {leaf()})"])

    def mutate(self, source, params):
        tokens = TOKEN.findall(source)
        i, x = self.r.randrange(len(tokens)), self.r.random()
        if x < .25:
            del tokens[i]
        elif x < .35:
            tokens.insert(i, tokens[i])
        elif x < .5 and i + 1 < len(tokens):
            tokens[i], tokens[i + 1] = tokens[i + 1], tokens[i]
        elif x < .7:
            tokens[i] = self.r.choice(params + SPLICE)
        elif x < .85:
            tokens.insert(i, self.r.choice(params + SPLICE))
        else:
            # Continue on a new line at the same or a deeper indentation.
            i = self.r.choice([k for k, t in enumerate(tokens) if t.isspace()] or [i])
            tokens[i] = "\n" + "    " * self.r.randint(0, 3)
        return "".join(tokens)

    def case(self, number):
        name, lang = f"f{number}", self.r.choice(LANGUAGES)
        kind = self.r.choice(["int", "int", "bool", "bool", "local", "local", "loop", "word", "std"])
        if lang == "go" and kind not in ("int", "bool"):
            kind = "bool"
        elif kind == "word" and lang not in ("c", "rust"):
            kind = "local"
        elif kind == "std" and lang == "c":
            kind = "int"
        params = self.r.sample(["x", "y", "lo", "hi", "n"], self.r.randint(1, 3))
        boolean, word, request = kind == "bool", None, {}
        if kind == "word":
            params = params[:1]
            word = self.r.choice(["signed char", "unsigned char", "signed short", "unsigned short"]
                                 if lang == "c" else ["i8", "u8", "i16", "u16"])
        header = self.signature(lang, name, params, boolean, word)
        opening, closing = (":\n", "") if lang == "python" else (" {\n", "}")
        if kind == "loop":
            source = self.loop(lang, header, params)
        elif kind == "word":
            source = self.word(lang, header, params[0])
        elif kind == "std":
            request["assume_stdlib"] = "minmax.v1"
            end = "" if lang == "python" else ";"
            source = f"{header}{opening}    return {self.standard(lang, params)}{end}\n{closing}"
        else:
            slots, start = None, ""
            if kind == "local":
                slots = ["v", "w"][:self.r.randint(1, 2)]
                form = {"c": "int {} = {};", "rust": "let mut {} = {};", "python": "{} = {}",
                        "typescript": "let {} = {};"}[lang]
                start = "".join(f"    {form.format(s, self.r.choice(params + NUMBERS))}\n"
                                for s in slots)
            source = f"{header}{opening}{start}{self.body(lang, params, boolean, 1, 0, slots)}{closing}"
        if self.r.random() < .55:
            for _ in range(self.r.choice([1, 1, 1, 2, 3])):
                source = self.mutate(source, params)
        numbers = SMALL if kind == "loop" else NUMBERS
        before = [self.atom(params, numbers) for _ in range(self.r.choice([0, 0, 1, 1, 2]))]
        if before:
            request["requires"] = " && ".join(before)
        if boolean:
            request["ensures"] = (f"result {self.r.choice(['==', '!='])} "
                                  f"{self.r.choice(['true', 'false'])}")
        else:
            p = self.r.choice(params)
            bound = self.r.choice([p, f"old({p})", self.r.choice(numbers)])
            request["ensures"] = f"result {self.r.choice(OPERATORS)} {bound}"
        if kind == "loop" and self.r.random() < .5:
            request["invariant"] = (f"current {self.r.choice(OPERATORS)} "
                                    f"{self.r.choice(params + SMALL)}")
        request.update(action="check", language=lang, symbol=name, source=source)
        return dict(kind=kind, params=params, word=word, boolean=boolean, request=request)


def holds(expression, values):
    text = re.sub(r"old\((\w+)\)", r"\1", expression).replace("&&", " and ")
    return eval(text.replace("true", "True").replace("false", "False"), {}, values)


def sample(case, r):
    """Legal inputs around every constant and the ends of the type."""
    low, high = I32
    if case["word"]:
        bits = 8 if "8" in case["word"] or "char" in case["word"] else 16
        low, high = ((0, 2**bits - 1) if case["word"][0] == "u" else
                     (-2**(bits - 1), 2**(bits - 1) - 1))
        points = range(low, high + 1, 1 if bits == 8 else 37)
    elif case["kind"] == "loop":
        points = range(-9, 10)
    else:
        request = case["request"]
        text = " ".join([request["source"].split("(", 1)[-1], request.get("requires", ""),
                         request["ensures"]])
        found = {int(x) for x in re.findall(r"-?\d+", text) if abs(int(x)) < 2**33}
        points = {v for k in found for v in (k - 1, k, k + 1, -k)}
        points |= {low, low + 1, high - 1, high, -2, -1, 0, 1, 2}
    points, n = sorted(v for v in points if low <= v <= high), len(case["params"])
    if len(points)**n <= 3000:
        rows = list(itertools.product(points, repeat=n))
    else:
        rows = [tuple(r.choice(points) for _ in range(n)) for _ in range(2500)]
    before = case["request"].get("requires")
    rows = [row for row in rows if not before or holds(before, dict(zip(case["params"], row)))]
    return r.sample(rows, min(len(rows), 300))


def program(lang, cases):
    """One main program. Its argument selects the function to run on its table."""
    out, names = [], []
    for case in cases:
        name, rows = case["request"]["symbol"], case["rows"]
        names.append(name)
        calls = []
        for row in rows:
            if lang == "c":
                kind = case["word"] or "int"
                args = ",".join(f"({kind})({v + 1}-1)" if v == I32[0] else f"({kind})({v})"
                                for v in row)
                calls.append(f'printf("%d\\n",(int){name}({args}));')
            elif lang == "go":
                calls.append(f"fmt.Println({name}({','.join(map(str, row))}))")
            else:
                args = ",".join(f"({v})" for v in row)
                calls.append(f'match std::panic::catch_unwind(||{name}({args}))'
                             '{Ok(v)=>println!("{}",v),Err(_)=>println!("PANIC")}')
        head = {"c": "static void t_%s(void)", "go": "func t_%s()", "rust": "fn t_%s()"}[lang] % name
        out.append(case["request"]["source"] + f"\n{head} {{\n" + "\n".join(calls) + "\n}")
    text = "\n".join(out)
    pick = list(enumerate(names))
    if lang == "c":
        return ("#include <stdio.h>\n#include <stdlib.h>\n#include <stdbool.h>\n" + text +
                "\nint main(int c,char **v){switch(atoi(v[1])){" +
                "".join(f"case {i}:t_{n}();break;" for i, n in pick) + "}return 0;}\n")
    if lang == "go":
        return ('package main\nimport ("fmt";"os";"strconv")\n' + text +
                "\nfunc main(){i,_:=strconv.Atoi(os.Args[1]);switch i {" +
                ";".join(f"case {i}:t_{n}()" for i, n in pick) + "}}\n")
    return ("#![allow(warnings)]\n" + text + "\nfn main(){std::panic::set_hook(Box::new(|_|{}));"
            "match std::env::args().nth(1).unwrap().parse::<i32>().unwrap(){" +
            "".join(f"{i}=>t_{n}()," for i, n in pick) + "_=>{}}}\n")


def run_compiled(lang, cases, work):
    """Build many functions at once. Bisect when one of them does not compile."""
    base = work / cases[0]["request"]["symbol"]
    source, binary = base.with_suffix({"c": ".c", "go": ".go", "rust": ".rs"}[lang]), base.with_suffix(".bin")
    source.write_text(program(lang, cases), encoding="utf-8", newline="")
    command = {"c": ["cc", "-std=c11", "-w", "-O1", "-fsanitize=undefined",
                     "-fno-sanitize-recover=all", source, "-o", binary],
               "go": ["go", "build", "-o", binary, source],
               "rust": ["rustc", "--edition=2021", "-C", "debug-assertions=on", source, "-o", binary]}[lang]
    built = subprocess.run(command, capture_output=True, text=True, cwd=work, check=False)
    if built.returncode:
        if len(cases) == 1:
            cases[0]["ran"] = ("rejected by the toolchain", built.stderr[:300])
            return
        half = len(cases) // 2
        run_compiled(lang, cases[:half], work)
        run_compiled(lang, cases[half:], work)
        return
    for i, case in enumerate(cases):
        run = subprocess.run([binary, str(i)], capture_output=True, text=True, timeout=60, check=False)
        case["ran"] = ("ok" if run.returncode == 0 else "undefined execution",
                       run.stdout.splitlines() or run.stderr[:300])
    binary.unlink()


def run_python(cases):
    for case in cases:
        scope, name = {}, case["request"]["symbol"]
        try:
            exec(compile(case["request"]["source"], name, "exec", dont_inherit=True), scope)
        except (SyntaxError, NameError) as error:
            case["ran"] = ("rejected by the toolchain", repr(error))
            continue
        try:
            case["ran"] = ("ok", [str(scope[name](*row)) for row in case["rows"]])
        except Exception as error:
            case["ran"] = ("undefined execution", repr(error))


def run_node(cases, work):
    """The accepted subset annotates only number and boolean, so erasing them needs no compiler."""
    entries = []
    for case in cases:
        text = re.sub(r":\s*(number|boolean)\b", "", case["request"]["source"])
        name = case["request"]["symbol"]
        path = work / f"{name}.mjs"
        path.write_text(f"{text}\nexport default {name};\n", encoding="utf-8", newline="")
        entries.append([path.as_uri(), case["rows"]])
    table, driver = work / "table.json", work / "driver.mjs"
    table.write_text(json.dumps(entries), encoding="utf-8")
    driver.write_text("""import fs from 'fs';
for (const [url, rows] of JSON.parse(fs.readFileSync(process.argv[2]))) {
  let f, out;
  try { f = (await import(url)).default; } catch (e) { out = ['rejected by the toolchain', String(e)]; }
  if (f) try { out = ['ok', rows.map(r => { const v = f(...r); return String(v === 0 ? 0 : v); })]; }
  catch (e) { out = ['undefined execution', String(e)]; }
  console.log(JSON.stringify(out));
}""", encoding="utf-8")
    run = subprocess.run(["node", driver, table], capture_output=True, text=True, check=True)
    for case, line in zip(cases, run.stdout.splitlines(), strict=True):
        case["ran"] = tuple(json.loads(line))


def disagreement(case, verdict, ensures=None):
    status, lines = case["ran"]
    if status != "ok":
        return f"{status}: {lines}"
    if len(lines) != len(case["rows"]):
        return "missing results"
    for row, line in zip(case["rows"], lines):
        text = line.strip().lower()
        if text in ("true", "false", "0", "1") and case["boolean"]:
            result = text in ("true", "1")
        elif re.fullmatch(r"-?\d+", text) and not case["boolean"]:
            result = int(text)
        else:
            return f"f{row} returned {line}"
        if not I32[0] <= result <= I32[1]:
            return f"f{row} = {result} leaves i32"
        good = holds(ensures or case["request"]["ensures"],
                     dict(zip(case["params"], row), result=result))
        if good != (verdict == "PROVEN"):
            return f"f{row} = {result}"
    return None


def decide(producer, seed, count):
    generator = Generator(seed)
    cases = [generator.case(i) for i in range(count)]
    chunks = [cases[i:i + 250] for i in range(0, count, 250)]
    with ThreadPoolExecutor(4) as pool:
        answers = pool.map(lambda chunk: call(producer, [c["request"] for c in chunk]), chunks)
        answers = list(itertools.chain.from_iterable(answers))
    decided = []
    for case, answer in zip(cases, answers, strict=True):
        case["verdict"] = answer["verdict"]
        # No runtime model here for a C pointer parameter.
        if answer["verdict"] == "UNKNOWN" or answer["profile"].startswith("c.nullness"):
            continue
        case["params"] = answer["parameters"]
        if answer["verdict"] == "PROVEN":
            case["rows"] = sample(case, generator.r)
        else:
            witness = answer["witness"]
            if witness.get("iterations", 0) > 10**6:
                continue
            case["rows"] = [tuple(witness["inputs"][p] for p in case["params"])]
        if case["rows"]:
            decided.append(case)
    return decided


def campaign(producer, seed, count, totals):
    by_language = defaultdict(list)
    for case in decide(producer, seed, count):
        by_language[case["request"]["language"]].append(case)
    with tempfile.TemporaryDirectory(prefix="cbm-fuzz-") as temp:
        work = Path(temp).resolve()
        with ThreadPoolExecutor(4) as pool:
            jobs = [pool.submit(run_compiled, lang, by_language[lang][i:i + 40], work)
                    for lang in ("c", "go", "rust") for i in range(0, len(by_language[lang]), 40)]
            for job in jobs:
                job.result()
        run_python(by_language["python"])
        run_node(by_language["typescript"], work)
    failures = []
    for lang, cases in by_language.items():
        for case in cases:
            problem = disagreement(case, case["verdict"])
            if problem:
                failures.append((seed, lang, case["verdict"], problem, case["request"]))
                continue
            totals[lang, case["verdict"]] += 1
            totals["executions"] += len(case["rows"])
            # The oracle itself must notice the opposite guarantee.
            opposite = re.sub(r" (<=|>=|==|!=|<|>) ", lambda m: f" {NEGATED[m[1]]} ",
                              case["request"]["ensures"])
            if not disagreement(case, case["verdict"], opposite):
                failures.append((seed, lang, "oracle accepts both", opposite, case["request"]))
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("producer", type=Path)
    parser.add_argument("--seed", type=int, action="append")
    parser.add_argument("--count", type=int, default=COUNT)
    args = parser.parse_args()
    missing = [tool for tool in TOOLS.values() if not shutil.which(tool)]
    if missing:
        sys.exit("Missing toolchain: " + ", ".join(missing))
    totals, failures = Counter(), []
    for seed in args.seed or SEEDS:
        failures += campaign(args.producer.resolve(), seed, args.count, totals)
    for seed, lang, verdict, problem, request in failures[:20]:
        print(f"seed {seed} {lang} {verdict}: {problem}\n{json.dumps(request)}")
    print({" ".join(k) if isinstance(k, tuple) else k: v for k, v in sorted(totals.items(), key=str)})
    empty = [(lang, verdict) for lang in LANGUAGES for verdict in ("PROVEN", "DISPROVEN")
             if not totals[lang, verdict]]
    if failures or empty:
        sys.exit(f"{len(failures)} disagreements, no comparisons for {empty}")


if __name__ == "__main__":
    main()
