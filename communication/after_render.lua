-- Quarto runs this script when it finishes the tutorial, because _quarto.yml has it in post-render.
--
-- Quarto adds to the page the two thousand icons of Bootstrap, and it uses one. Here we remove the
-- others from the style sheet, so your browser downloads 1 KB where it used to download 99 KB.

local site = os.getenv("QUARTO_PROJECT_OUTPUT_DIR")
local style_sheet = site .. "/site_libs/bootstrap/bootstrap-icons.css"

local function read(path)
  local file <close> = assert(io.open(path))
  return file:read("a")
end

-- An icon can be in the page, or in the script that adds the buttons when the page opens
local page = read(site .. "/data_pipeline_mage.html") .. read(site .. "/site_libs/quarto-html/quarto.js")

local lines = {}
for line in read(style_sheet):gmatch("([^\n]*)\n") do
  -- Each icon has its own line, like .bi-check::before { content: "\f26b"; }
  local icon = line:match("^%.(bi%-[%w-]+)::before")
  if not icon or page:find(icon, 1, true) then
    table.insert(lines, line)
  end
end

local file <close> = assert(io.open(style_sheet, "w"))
file:write(table.concat(lines, "\n"), "\n")
