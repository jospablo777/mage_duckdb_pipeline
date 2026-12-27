# The charts of the article.
#
# All of them share the font, the colors and the theme, so they look like a family. Each chart has
# two versions, one for the light mode of the page and another for the dark mode. We write it once,
# as a function that receives the colors of a mode, and both_modes() draws it with each of them.
#
# In the article, the chunk needs "#| renderings: [light, dark]", and Quarto shows the version of
# the mode you are using.

library(dplyr)
library(ggplot2)
library(readr)

# ---- Colors, font and theme ----

# The font of the diagrams. It is a variable font: a single file has all the weights.
work_sans <- function(weight) {
  systemfonts::register_font(
    paste("Work Sans", weight),
    plain = "diagrams/fonts/WorkSans.ttf",
    variation = systemfonts::font_variation(weight = weight)
  )
  paste("Work Sans", weight)
}
text_font <- work_sans(500)
title_font <- work_sans(650)

# The colors of the data. They read well on a light and on a dark page, and in this order people
# with color blindness can tell each one from its neighbors.
blue <- "#0098BB"
coral <- "#EF5843"
royal <- "#5577E8"
yellow <- "#C29000"
pink <- "#D9629A"
lime <- "#789F28"
lavender <- "#9174CF"
teal <- "#1F9D7F"
gray <- "#8595A3"

# The colors of everything else depend on the mode
inks <- list(
  light = list(page = "#FFFFFF", text = "#1E2A38", muted = "#52687A", quiet = "#B4C0CB", grid = "#E4E9EE"),
  dark = list(page = "#17212C", text = "#E6EBF0", muted = "#A9B8C6", quiet = "#52667A", grid = "#2A3948")
)

both_modes <- function(chart) {
  for (ink in inks) {
    print(chart(ink))
  }
}

theme_article <- function(ink) {
  theme_minimal(base_size = 12, base_family = text_font) +
    theme(
      plot.background = element_rect(fill = ink$page, color = NA),
      plot.title = element_text(family = title_font, color = ink$text, size = 14),
      plot.subtitle = element_text(color = ink$muted, size = 11, margin = margin(b = 12)),
      plot.title.position = "plot",
      plot.margin = margin(8, 16, 8, 8),
      axis.text = element_text(color = ink$muted),
      axis.title = element_text(color = ink$muted, size = 10.5),
      strip.text = element_text(family = title_font, color = ink$text, size = 11.5, hjust = 0),
      strip.clip = "off",
      panel.grid.major = element_line(color = ink$grid, linewidth = 0.4),
      panel.grid.minor = element_blank(),
      legend.position = "none"
    )
}

# ggplot draws labels with its own font, so we have to give them ours
label <- function(...) {
  geom_text(..., family = text_font, size = 3.6)
}

# ---- Our problem ----

trends_chart <- function(ink) {
  # This data set comes from Google Trends, and has all the searches in the US since 2004
  trends <- read_csv("../data/data_engineer_us_30Dec2024.csv", show_col_types = FALSE) %>%
    mutate(month = as.Date(paste0(Month, "-01")))
  you_start <- as.Date("2020-01-01")

  ggplot(trends, aes(month, `data engineer`)) +
    geom_vline(xintercept = you_start, linetype = "dashed", color = coral, linewidth = 0.7) +
    geom_line(color = blue, linewidth = 0.9) +
    annotate(
      "text", x = you_start - 90, y = 97, label = "You start here:\nJanuary 2020",
      hjust = 1, vjust = 1, lineheight = 1.05, color = ink$text, family = text_font, size = 3.8
    ) +
    scale_x_date(date_breaks = "4 years", date_labels = "%Y") +
    labs(
      title = "Searches for \"data engineer\" on Google, in the US",
      subtitle = "From January 2004 to December 2024. The month with the most searches is 100.",
      x = NULL, y = NULL
    ) +
    theme_article(ink)
}

# ---- The old source against the new one ----

sources_chart <- function(ink) {
  months <- read_csv("../data/old_and_new_api_by_month.csv", show_col_types = FALSE)
  measures <- c(rows = "Rows", bottles = "Bottles", dollars = "Dollars", liters = "Liters")

  differences <- lapply(names(measures), function(name) {
    tibble(
      month = months$month,
      measure = measures[[name]],
      percent = 100 * (months[[paste0(name, "_new")]] / months[[paste0(name, "_old")]] - 1)
    )
  }) %>%
    bind_rows() %>%
    mutate(measure = factor(measure, levels = measures), different = abs(percent) > 0.01)

  notes <- tibble(
    measure = factor(c("Dollars", "Liters"), levels = measures),
    month = as.Date("2025-05-01"),
    percent = c(-0.75, -3.4),
    note = c("-0.2%", "-3.2 to -3.6%")
  )

  ggplot(differences, aes(month, percent)) +
    geom_point(aes(color = different, size = different)) +
    label(data = notes, aes(label = note), color = ink$text, hjust = 1) +
    facet_wrap(~measure, ncol = 2) +
    scale_color_manual(values = c(`FALSE` = blue, `TRUE` = coral)) +
    scale_size_manual(values = c(`FALSE` = 0.9, `TRUE` = 2.2)) +
    scale_y_continuous(limits = c(-4, 1), labels = function(percent) paste0(percent, "%")) +
    scale_x_date(date_breaks = "4 years", date_labels = "%Y") +
    labs(
      title = "The new source has the same sales as the old one",
      subtitle = "Difference between both in each of the 172 months that they share",
      x = NULL, y = NULL
    ) +
    theme_article(ink) +
    theme(panel.spacing = unit(1.4, "lines"))
}

# ---- The first load ----

first_load_chart <- function(ink) {
  years <- read_csv("../benchmarks/results/first_load.csv", show_col_types = FALSE) %>%
    mutate(
      minutes = (landed - started) / 60,
      # The years that had to share the connection from the start to the end
      crawled = minutes > 3,
      note = if_else(crawled, sprintf("%.1f minutes", minutes), "")
    )

  ggplot(years, aes(y = factor(year, levels = rev(year)))) +
    geom_segment(
      aes(x = started / 60, xend = landed / 60, color = crawled),
      linewidth = 4.2, lineend = "butt"
    ) +
    label(aes(x = landed / 60 + 0.12, label = note), color = ink$text, hjust = 0) +
    scale_color_manual(values = c(`FALSE` = blue, `TRUE` = coral)) +
    scale_x_continuous(breaks = seq(0, 12, 2), limits = c(0, 13.2), expand = expansion(mult = c(0.01, 0))) +
    labs(
      title = "One download takes almost the whole connection",
      subtitle = "When each year started to download, and when it landed",
      x = "Minutes since the start of the pipeline", y = NULL
    ) +
    theme_article(ink) +
    theme(panel.grid.major.y = element_blank())
}

# ---- How far ahead Polars reads ----

read_ahead_chart <- function(ink) {
  measures <- c(gigabytes = "Peak of RAM, in GB", seconds = "Time, in seconds")
  results <- read_csv("../benchmarks/results/read_ahead.csv", show_col_types = FALSE) %>%
    summarise(
      gigabytes = median(peak_memory_mb) / 1000,
      seconds = median(seconds),
      .by = groups
    )
  results <- lapply(names(measures), function(name) {
    tibble(groups = results$groups, measure = measures[[name]], value = results[[name]])
  }) %>%
    bind_rows() %>%
    mutate(measure = factor(measure, levels = measures), ours = groups == 4)
  notes <- filter(results, groups %in% c(4, 512))

  ggplot(results, aes(groups, value)) +
    geom_line(color = ink$quiet, linewidth = 0.8) +
    geom_point(aes(color = ours, size = ours)) +
    label(
      data = notes, aes(label = sprintf("%.1f", value)),
      color = ink$text, vjust = -1.1, hjust = 0.5
    ) +
    facet_wrap(~measure, scales = "free_y") +
    scale_color_manual(values = c(`FALSE` = blue, `TRUE` = coral)) +
    scale_size_manual(values = c(`FALSE` = 1.9, `TRUE` = 3.4)) +
    scale_x_continuous(trans = "log2", breaks = c(1, 4, 16, 64, 256)) +
    scale_y_continuous(limits = c(0, NA), expand = expansion(mult = c(0, 0.18))) +
    coord_cartesian(clip = "off") +
    labs(
      title = "With 4 groups the copy takes the same time and seven times less RAM",
      subtitle = "Copy of 35.5 million rows from Parquet to Parquet. We chose the coral point.",
      x = "Groups of rows that Polars reads ahead", y = NULL
    ) +
    theme_article(ink) +
    theme(panel.spacing = unit(2, "lines"))
}

# ---- The ways to store the sales ----

layouts_chart <- function(ink) {
  results <- read_csv("../benchmarks/results/layouts.csv", show_col_types = FALSE) %>%
    mutate(
      layout = factor(layout, levels = rev(unique(layout))),
      question = factor(question, levels = unique(question)),
      note = if_else(milliseconds < 10, sprintf("%.1f", milliseconds), sprintf("%.0f", milliseconds))
    )

  ggplot(results, aes(milliseconds, layout)) +
    geom_col(aes(fill = layout == "One file per month"), width = 0.62) +
    label(aes(label = note), color = ink$text, hjust = -0.25) +
    facet_wrap(~question, ncol = 2) +
    scale_fill_manual(values = c(`FALSE` = ink$quiet, `TRUE` = blue)) +
    scale_x_continuous(expand = expansion(mult = c(0, 0.14))) +
    labs(
      title = "Every option answers in less than a tenth of a second",
      subtitle = "Milliseconds that DuckDB needs for four questions about 35.5 million rows",
      x = NULL, y = NULL
    ) +
    theme_article(ink) +
    theme(
      panel.grid.major = element_blank(),
      axis.text.x = element_blank(),
      panel.spacing.y = unit(1, "lines")
    )
}

# ---- The benchmark ----

contenders <- c(
  old = "Original",
  python = "New, in Python",
  rust = "New, in Rust"
)
contender_colors <- c(Original = gray, `New, in Python` = blue, `New, in Rust` = coral)

runs <- function() {
  read_csv("../benchmarks/results/runs.csv", show_col_types = FALSE) %>%
    summarise(across(where(is.numeric), median), .by = c(pipeline, years))
}

benchmark_chart <- function(ink) {
  results <- runs() %>%
    filter(years == 5, pipeline %in% names(contenders))
  measures <- list(
    `Time` = list(results$seconds, "%.1f s"),
    `Peak of RAM` = list(results$peak_memory_mb / 1000, "%.1f GB"),
    `CPU time` = list(results$cpu_seconds, "%.0f s"),
    `Cores at work, on average` = list(results$cores, "%.1f"),
    `Written to disk` = list(results$disk_written_mb / 1000, "%.1f GB"),
    `Size of the final table` = list(results$table_mb, "%.0f MB")
  )
  results <- lapply(names(measures), function(name) {
    values <- measures[[name]][[1]]
    tibble(
      pipeline = contenders[results$pipeline],
      measure = name,
      value = values,
      note = sprintf(measures[[name]][[2]], values)
    )
  }) %>%
    bind_rows() %>%
    mutate(
      pipeline = factor(pipeline, levels = rev(contenders)),
      measure = factor(measure, levels = names(measures))
    )

  ggplot(results, aes(value, pipeline)) +
    geom_col(aes(fill = pipeline), width = 0.64) +
    label(aes(label = note), color = ink$text, hjust = -0.15) +
    facet_wrap(~measure, ncol = 2, scales = "free_x") +
    scale_fill_manual(values = contender_colors) +
    scale_x_continuous(expand = expansion(mult = c(0, 0.24))) +
    labs(
      title = "The old pipeline and the new ones",
      subtitle = "Five years of sales, 10.7 million rows. Median of three runs.",
      x = NULL, y = NULL
    ) +
    theme_article(ink) +
    theme(
      panel.grid.major = element_blank(),
      axis.text.x = element_blank(),
      panel.spacing.y = unit(1, "lines")
    )
}

memory_chart <- function(ink) {
  memory <- read_csv("../benchmarks/results/memory.csv", show_col_types = FALSE) %>%
    filter(years == 5, pipeline %in% names(contenders)) %>%
    mutate(pipeline = contenders[pipeline])
  notes <- tibble(
    pipeline = contenders[c("old", "python")],
    second = c(56, 9.5),
    memory_mb = c(37600, 1500),
    note = c("Original: up to 36.1 GB", "The new ones finish here, with 1.1 GB (Python) and 0.8 GB (Rust)")
  )

  ggplot(memory, aes(second, memory_mb / 1000)) +
    geom_hline(yintercept = 24, linetype = "dashed", color = ink$muted, linewidth = 0.5) +
    annotate(
      "text", x = 0, y = 25.3, label = "The RAM of our computer: 24 GB",
      hjust = 0, color = ink$muted, family = text_font, size = 3.6
    ) +
    geom_line(aes(color = pipeline), linewidth = 0.9) +
    label(data = notes, aes(label = note), color = ink$text, hjust = c(0.5, 0)) +
    scale_color_manual(values = contender_colors) +
    scale_x_continuous(breaks = seq(0, 80, 10)) +
    scale_y_continuous(breaks = seq(0, 36, 6), limits = c(0, 39)) +
    labs(
      title = "The RAM of each pipeline while it works",
      subtitle = "Gigabytes of all its processes together, with five years of sales",
      x = "Seconds since the start", y = NULL
    ) +
    theme_article(ink)
}

savings_chart <- function(ink) {
  names <- c(
    old = "Original",
    old_on_mageml = "Original code, on MageML",
    rust_without_chain = "New in Rust, a program per block",
    python = "New, in Python",
    rust = "New in Rust, compiled as a chain"
  )
  results <- runs() %>%
    filter(years == 5) %>%
    mutate(
      gigabytes = peak_memory_mb / 1000,
      name = factor(names[pipeline], levels = rev(names))
    )

  ggplot(results, aes(gigabytes, name)) +
    geom_col(aes(fill = pipeline), width = 0.6) +
    label(aes(label = sprintf("%.1f GB", gigabytes)), color = ink$text, hjust = -0.15) +
    scale_fill_manual(values = c(python = blue, rust = coral), na.value = ink$quiet) +
    scale_x_continuous(expand = expansion(mult = c(0, 0.14))) +
    labs(
      title = "The pipelines that pass a plan between blocks need around 1 GB",
      subtitle = "Peak of RAM with five years of sales. In gray, the ones that pass complete tables.",
      x = NULL, y = NULL
    ) +
    theme_article(ink) +
    theme(panel.grid.major = element_blank(), axis.text.x = element_blank())
}

# ---- The analysis ----

# The liquor types, from the most to the least sold, and at the end the ones we couldn't classify
liquor_colors <- c(
  Whisky = blue, Vodka = coral, Rum = royal, Tequila = yellow, Brandy = pink, Schnapps = lime,
  Gin = lavender, Cream = teal, Mezcal = "#E07B00", Other = gray
)

mezcal_chart <- function(ink, mezcal_per_year) {
  ggplot(mezcal_per_year, aes(factor(year), bottles)) +
    geom_col(aes(alpha = year %in% c(2016, 2026)), fill = liquor_colors[["Mezcal"]], width = 0.68) +
    label(aes(label = scales::label_comma()(bottles)), color = ink$text, vjust = -0.6) +
    # The first and the last year are not complete, so they have a lighter color
    scale_alpha_manual(values = c(`FALSE` = 1, `TRUE` = 0.55)) +
    scale_y_continuous(expand = expansion(mult = c(0, 0.12))) +
    labs(
      title = "Since 2022, the stores buy around 15,000 bottles of mezcal per year",
      subtitle = "In 2016 the sales started on August 30, and the data of 2026 goes until November.",
      x = NULL, y = NULL
    ) +
    theme_article(ink) +
    theme(panel.grid.major = element_blank(), axis.text.y = element_blank())
}
