-- Shows each diagram and each screenshot in the version of the page: light or dark.
--
-- In the article we write ![Caption](img/diagrams/hub.svg), and this filter puts hub-light.svg and
-- hub-dark.svg in its place. Quarto hides the one that doesn't match the mode of the page.
--
-- The screen readers need a text that describes the image. In a diagram it is the description that
-- draw.py wrote inside of the file. In a screenshot it is the fig-alt that we give in the article.

local modes = {"light", "dark"}

local function description(path)
  local file = assert(io.open(path), "Run draw.py first: we didn't find " .. path)
  local svg = file:read("a")
  file:close()
  return svg:match("<desc>(.-)</desc>"):gsub("&quot;", '"'):gsub("&#x27;", "'"):gsub("&amp;", "&")
end

-- The image in one of the modes. It is nil for the other images of the article, like the memes.
local function version(image, mode)
  local folder, name, extension = image.src:match("^img/(%a+)/(.+)(%.%a+)$")
  if folder ~= "diagrams" and folder ~= "screens" then
    return nil
  end
  if name:match("%-light$") or name:match("%-dark$") then
    return nil
  end
  local result = image:clone()
  result.src = "img/" .. folder .. "/" .. name .. "-" .. mode .. extension
  result.classes:extend({folder == "diagrams" and "diagram" or "screen", mode .. "-content"})
  result.attributes["alt"] = image.attributes["fig-alt"] or description(result.src)
  result.attributes["fig-alt"] = nil
  return result
end

-- Quarto keeps a single image in the figures without a number, so we need two complete figures
local function Figure(figure)
  local figures = {}
  for _, mode in ipairs(modes) do
    local changed = false
    local copy = figure:walk({
      Image = function(image)
        local result = version(image, mode)
        changed = changed or result ~= nil
        return result
      end
    })
    if not changed then
      return nil
    end
    table.insert(figures, pandoc.Div({copy}, pandoc.Attr("", {mode .. "-content"})))
  end
  return figures
end

-- The numbered figures can have both images inside, and that way they keep a single number
local function Image(image)
  local light, dark = version(image, "light"), version(image, "dark")
  if light then
    return {light, dark}
  end
end

-- The article has more than 60 images, and the browser downloads each one when the reader gets close
-- to it. We write the width and the height too, so the browser leaves the space ready and the links
-- of the page go to the right place. The first image goes with loading="eager" in the article.
local function lazy(image)
  local file = io.open(image.src, "rb")
  if image.attributes["loading"] or not file then
    return nil
  end
  local size = pandoc.image.size(file:read("a"))
  file:close()
  image.attributes["loading"] = "lazy"
  local width = tonumber(image.attributes["width"] or size.width)
  if width then -- A width like 70% isn't a number, and the browser finds the height on its own
    image.attributes["width"] = string.format("%.0f", width)
    image.attributes["height"] = string.format("%.0f", width * size.height / size.width)
  end
  return image
end

return {{Figure = Figure}, {Image = Image}, {Image = lazy}}
