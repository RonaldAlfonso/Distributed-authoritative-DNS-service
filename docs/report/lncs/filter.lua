-- Pandoc filter for the LNCS edition: small type for tables and code, a landscape page for what is too wide.

local WIDE_CODE = 90   -- characters: a code block wider than this goes on a landscape page
local WIDE_TABLE = 5   -- columns: in a section built with -M landscape_tables=true, a table this wide goes on a landscape page
local landscape_tables = false

local function raw(s) return pandoc.RawBlock("latex", s) end

function CodeBlock(el)
  local width, lines = 0, 0
  for line in (el.text .. "\n"):gmatch("(.-)\n") do
    width = math.max(width, utf8.len(line) or #line)
    lines = lines + 1
  end
  local body = "\\begin{verbatim}\n" .. el.text .. "\n\\end{verbatim}"
  if width > 125 then
    -- A wide diagram gets a landscape page of its own.
    return raw("\\begin{landscape}\\begingroup\\fontsize{7}{8}\\selectfont\n" .. body .. "\n\\endgroup\\end{landscape}")
  end
  if width > WIDE_CODE then
    -- A few wide lines (commands) shrink to fit the text width instead: 342 pt of a mono font scaled 0.82, 0.6 em a glyph.
    local size = math.min(7, 342 / (0.6 * 0.82 * width))
    return raw(string.format("\\begingroup\\fontsize{%.1f}{%.1f}\\selectfont\n%s\n\\endgroup", size, size * 1.2, body))
  end
  return raw("\\begingroup\\scriptsize\n" .. body .. "\n\\endgroup")
end

-- Column widths from the text in each column (the 80th percentile of its cell lengths, damped), so prose gets room.
local function set_widths(el)
  local n = #el.colspecs
  local cols, longest = {}, {}
  for j = 1, n do cols[j] = {}; longest[j] = 4 end
  local function take(rows)
    for _, row in ipairs(rows) do
      for j, cell in ipairs(row.cells) do
        if j <= n then
          local text = pandoc.utils.stringify(cell.contents)
          table.insert(cols[j], utf8.len(text) or #text)
          for word in text:gmatch("%S+") do
            longest[j] = math.max(longest[j], math.min(utf8.len(word) or #word, 22))
          end
        end
      end
    end
  end
  take(el.head.rows)
  for _, body in ipairs(el.bodies) do take(body.body) end
  local weights, total = {}, 0
  for j = 1, n do
    table.sort(cols[j])
    local typical = cols[j][math.max(1, math.ceil(#cols[j] * 0.8))] or 1
    weights[j] = math.max(6, math.min(typical, 400)) ^ 0.75
    total = total + weights[j]
  end
  -- No column narrower than its longest word (bold labels are wider, hence the margin); the rest share what is left.
  local line = (n >= WIDE_TABLE) and 170 or 105   -- characters of \\scriptsize text across the page
  local floor, fixed, free = {}, 0, 0
  for j = 1, n do
    floor[j] = (longest[j] * 1.2 + 2) / line
    if floor[j] >= weights[j] / total then fixed = fixed + floor[j] else free = free + weights[j] end
  end
  for j = 1, n do
    local w
    if floor[j] >= weights[j] / total then w = floor[j] else w = (1 - fixed) * weights[j] / free end
    el.colspecs[j] = { el.colspecs[j][1], 0.98 * w }
  end
end

function Table(el)
  set_widths(el)
  local wide = landscape_tables and #el.colspecs >= WIDE_TABLE
  local open = wide and "\\begin{landscape}\\begingroup\\scriptsize" or "\\begingroup\\scriptsize"
  local close = wide and "\\endgroup\\end{landscape}" or "\\endgroup"
  return { raw(open), el, raw(close) }
end

function Para(el)
  -- A paragraph that is only an image is a figure across the text width.
  if #el.content == 1 and el.content[1].t == "Image" then
    return raw("\\par\\smallskip\\noindent\\begin{minipage}{\\textwidth}\\centering\\includegraphics[width=\\textwidth,height=0.40\\textheight,keepaspectratio]{"
      .. el.content[1].src .. "}\\end{minipage}\\par\\smallskip")
  end
end

-- Pandoc runs Meta before the blocks only when the filter is split in two passes.
return {
  { Meta = function(m) landscape_tables = m.landscape_tables == true end },
  { CodeBlock = CodeBlock, Table = Table, Para = Para },
}
