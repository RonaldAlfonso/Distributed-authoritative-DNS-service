"""Build the whole report, as one Markdown file (informe.md) and as the LNCS edition (informe.pdf), from the sections.

The Markdown files in docs/report/secciones/ are the source; this script only joins and typesets them. It needs pandoc and tectonic
(brew install pandoc tectonic) and, to draw the Mermaid diagram, Google Chrome. Run it from anywhere:

    python3 docs/report/lncs/build.py

informe.md is the sections one after the other, under the title, authors and abstract of main.tex, with links between
sections turned into links inside the file and the references of main.tex at the end. For the PDF, per section, it replaces the Mermaid block by the drawn figure, turns links between sections into links
inside the PDF and links to other files of the repository into links to GitHub, sets each table's column widths from its
contents, and converts the result to LaTeX with pandoc. main.tex holds the LNCS front matter and includes the sections. llncs.cls is Springer's class, version 2.26 from CTAN
(macros/latex/contrib/llncs, CC BY 4.0), kept here so the build needs nothing else.
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
REPORT = os.path.dirname(HERE)
SECTIONS_DIR = os.path.join(REPORT, "secciones")
ROOT = os.path.dirname(os.path.dirname(REPORT))
REPO_URL = "https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service"
SECTIONS = ["1-service.md", "2-architecture.md", "3-components.md", "4-operation.md", "5-failures.md",
            "6-evolution.md", "decisions.md"]
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
MERMAID_JS = "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js"
BUILD = os.path.join(HERE, "build")


def slug(heading):
    """GitHub's anchor for a heading (pandoc's gfm_auto_identifiers gives the same)."""
    h = re.sub(r"`", "", heading).strip().lower()
    h = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", h)
    h = re.sub(r"[^\w\- ]", "", h, flags=re.U)
    return h.replace(" ", "-")


def first_heading(path):
    for line in open(path, encoding="utf-8"):
        m = re.match(r"#\s+(.*?)\s*$", line)
        if m:
            return slug(m.group(1))
    raise SystemExit(f"{path} has no heading")


def rewrite_links(text, name, tops):
    """Section links stay inside the PDF; every other relative link points at the file on GitHub."""

    def fix(m):
        label, target = m.group(1), m.group(2)
        if re.match(r"[a-z]+:", target) or target.startswith("#"):
            return m.group(0)
        path, _, anchor = target.partition("#")
        if path in tops:
            return f"[{label}](#{anchor or tops[path]})"
        full = os.path.normpath(os.path.join(SECTIONS_DIR, path))
        rel = os.path.relpath(full, ROOT).replace(os.sep, "/")
        kind = "tree" if os.path.isdir(full) else "blob"
        return f"[{label}]({REPO_URL}/{kind}/main/{rel}{'#' + anchor if anchor else ''})"

    return re.sub(r"(?<!!)\[((?:[^\[\]]|\[[^\]]*\])*)\]\(([^)\s]+)\)", fix, text)


def cell_weights(rows):
    """Column weights from the length of the text in each column: long prose gets room, short codes do not."""
    lengths = [[len(re.sub(r"\]\([^)]*\)|[`*\[]", "", c)) for c in r] for r in rows]
    cols = max(len(r) for r in lengths)
    weights = []
    for j in range(cols):
        col = sorted(r[j] for r in lengths if j < len(r))
        typical = col[int(len(col) * 0.8)] if col else 1
        weights.append(max(6, min(typical, 400)) ** 0.75)
    total = sum(weights)
    return [max(4, round(60 * w / total)) for w in weights]


def split_row(line):
    cells, cur, code = [], "", False
    for ch in line.strip()[1:-1]:
        if ch == "`":
            code = not code
        if ch == "|" and not code:
            cells.append(cur.strip())
            cur = ""
        else:
            cur += ch
    cells.append(cur.strip())
    return cells


def set_table_widths(text):
    """Rewrite each separator row with dashes in proportion to the column weights; pandoc reads widths from them."""
    lines = text.split("\n")
    out, i = [], 0
    while i < len(lines):
        if (lines[i].startswith("|") and i + 1 < len(lines)
                and re.match(r"^\|[-: |]+\|\s*$", lines[i + 1])):
            j = i + 2
            while j < len(lines) and lines[j].startswith("|"):
                j += 1
            rows = [split_row(lines[i])] + [split_row(l) for l in lines[i + 2:j]]
            seps = split_row(lines[i + 1])
            weights = cell_weights(rows)
            new = []
            for k, w in enumerate(weights):
                s = seps[k] if k < len(seps) else "-"
                new.append((":" if s.startswith(":") else "") + "-" * w + (":" if s.endswith(":") and len(s) > 1 else ""))
            out += [lines[i], "|" + "|".join(new) + "|"] + lines[i + 2:j]
            i = j
        else:
            out.append(lines[i])
            i += 1
    return "\n".join(out)


def draw_mermaid(source, pdf):
    """Draw a Mermaid diagram as a vector PDF cut to its own size, with headless Chrome."""
    tmp = tempfile.mkdtemp()
    page = os.path.join(tmp, "m.html")
    with open(page, "w", encoding="utf-8") as f:
        f.write(f"""<!DOCTYPE html><html><head><meta charset="utf-8"><script src="{MERMAID_JS}"></script>
<style>body{{margin:0}}</style></head><body><pre class="mermaid">{source}</pre>
<script>mermaid.initialize({{startOnLoad:false, theme:'neutral', fontFamily:'Helvetica', themeVariables:{{fontSize:'17px'}},
 sequence:{{actorMargin:24, boxMargin:6, messageFontSize:18, noteFontSize:18, actorFontSize:18}}}});
mermaid.run().then(()=>{{const s=document.querySelector('svg');const v=s.viewBox.baseVal;
s.style.maxWidth='none';s.setAttribute('width',v.width);s.setAttribute('height',v.height);
const w=Math.ceil(v.width)+2,h=Math.ceil(v.height)+2;
s.style.display='block';document.body.replaceChildren(s);
const st=document.createElement('style');st.textContent='@page{{size:'+w+'px '+h+'px;margin:0}} html,body{{margin:0;padding:0;overflow:hidden;height:'+h+'px}}';
document.head.appendChild(st);document.title='done';}});</script></body></html>""")
    subprocess.run([CHROME, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", "--virtual-time-budget=15000", "--window-size=3000,3000",
                    f"--print-to-pdf={pdf}", "file://" + page], check=True, capture_output=True)
    shutil.rmtree(tmp)


def convert(name, tops):
    with open(os.path.join(SECTIONS_DIR, name), encoding="utf-8") as f:
        text = f.read()
    for k, block in enumerate(re.findall(r"```mermaid\n(.*?)```", text, flags=re.S)):
        pdf = os.path.join(BUILD, f"{name[:-3]}-mermaid-{k}.pdf")
        # On a page, a diagram drawn top to bottom fits the narrow LNCS column better than left to right.
        draw_mermaid(block.replace("flowchart LR", "flowchart TB", 1), pdf)
        text = text.replace(f"```mermaid\n{block}```", f"![](build/{os.path.basename(pdf)})", 1)
    # A picture of the repository is found by its path from the report, whatever folder pandoc and tectonic run in.
    text = re.sub(r"!\[([^\]]*)\]\((?!build/|[a-z]+:)([^)\s]+)\)",
                  lambda m: f"![{m.group(1)}]({os.path.normpath(os.path.join(SECTIONS_DIR, m.group(2)))})", text)
    text = rewrite_links(text, name, tops)
    src = os.path.join(BUILD, name)
    with open(src, "w", encoding="utf-8") as f:
        f.write(text)
    tex = os.path.join(BUILD, name[:-3] + ".tex")
    subprocess.run(["pandoc", "-f", "gfm+gfm_auto_identifiers+smart", "-t", "latex", "--columns=20", "--wrap=preserve",
                    "--syntax-highlighting=none", *(["-M", "landscape_tables=true"] if name == "decisions.md" else []), "--lua-filter", os.path.join(HERE, "filter.lua"), src, "-o", tex],
                   check=True)
    return tex


def latex_to_markdown(text, keys):
    """The few LaTeX forms of main.tex's front matter and references, in Markdown."""
    text = re.sub(r"~?\\cite\{([^}]*)\}", lambda m: " [" + ", ".join(str(keys.index(k.strip()) + 1) for k in m.group(1).split(",")) + "]", text)
    text = re.sub(r"\\url\{([^}]*)\}", r"<\1>", text)
    text = text.replace("~", " ").replace("--", "–").replace("\\\\", " ")
    return re.sub(r"\s+", " ", text).strip()


def front_and_back():
    """Title, authors, abstract, keywords and references, read from main.tex so that both editions say the same."""
    tex = open(os.path.join(HERE, "main.tex"), encoding="utf-8").read()
    items = re.findall(r"\\bibitem\{([^}]*)\}(.*?)(?=\\bibitem|\\end\{thebibliography\})", tex, flags=re.S)
    keys = [k for k, _ in items]
    title = latex_to_markdown(re.search(r"\\title\{(.*?)\}\n", tex).group(1), keys)
    authors = latex_to_markdown(re.search(r"\\author\{(.*?)\}\n", tex).group(1).replace("\\and", "y"), keys)
    institute = [latex_to_markdown(p, keys) for p in re.search(r"\\institute\{(.*?)\}\n", tex, flags=re.S).group(1).split("\\\\")]
    abstract = re.search(r"\\begin\{abstract\}(.*?)\\keywords", tex, flags=re.S).group(1)
    keywords = re.search(r"\\keywords\{(.*?)\}", tex).group(1).split("\\and")
    front = (f"# {title}\n\n**{authors}**  \n" + "  \n".join(institute) + "\n\n"
             "> Este archivo reúne las secciones de [secciones/](secciones/) en un solo documento y lo genera "
             "`python3 docs/report/lncs/build.py`: no se edita a mano. La edición LNCS es [informe.pdf](informe.pdf).\n\n"
             f"**Resumen.** {latex_to_markdown(abstract, keys)}\n\n"
             f"**Palabras clave:** {', '.join(latex_to_markdown(k, keys) for k in keywords)}.\n")
    back = "## Referencias\n\n" + "\n".join(f"{i}. {latex_to_markdown(t, keys)}" for i, (_, t) in enumerate(items, 1)) + "\n"
    return front, back


def write_markdown(tops):
    """informe.md: every section in order, one heading level down, with links written from docs/report/."""

    def fix(m):
        bang, label, target = m.groups()
        if re.match(r"[a-z]+:", target) or target.startswith("#"):
            return m.group(0)
        path, _, anchor = target.partition("#")
        if path in tops and not bang:
            return f"[{label}](#{anchor or tops[path]})"
        rel = os.path.relpath(os.path.normpath(os.path.join(SECTIONS_DIR, path)), REPORT).replace(os.sep, "/")
        return f"{bang}[{label}]({rel}{'#' + anchor if anchor else ''})"

    front, back = front_and_back()
    parts = [front]
    for name in SECTIONS:
        lines, fence = [], False
        for line in open(os.path.join(SECTIONS_DIR, name), encoding="utf-8").read().rstrip("\n").split("\n"):
            if line.startswith("```"):
                fence = not fence
            lines.append("#" + line if not fence and re.match(r"#+ ", line) else line)
        parts.append(re.sub(r"(!?)\[((?:[^\[\]]|\[[^\]]*\])*)\]\(([^)\s]+)\)", fix, "\n".join(lines)) + "\n")
    parts.append(back)
    with open(os.path.join(REPORT, "informe.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(parts))
    print("wrote", os.path.relpath(os.path.join(REPORT, "informe.md"), ROOT))


def main():
    for tool in ("pandoc", "tectonic"):
        if not shutil.which(tool):
            raise SystemExit(f"{tool} is not installed: brew install pandoc tectonic")
    os.makedirs(BUILD, exist_ok=True)
    tops = {name: first_heading(os.path.join(SECTIONS_DIR, name)) for name in SECTIONS}
    write_markdown(tops)
    tops["../README.md"] = tops["1-service.md"]
    for name in SECTIONS:
        convert(name, tops)
    subprocess.run(["tectonic", "--keep-logs", "--outdir", BUILD, os.path.join(HERE, "main.tex")], check=True, cwd=HERE)
    shutil.copy(os.path.join(BUILD, "main.pdf"), os.path.join(REPORT, "informe.pdf"))
    print("wrote", os.path.relpath(os.path.join(REPORT, "informe.pdf"), ROOT))


if __name__ == "__main__":
    sys.exit(main())
