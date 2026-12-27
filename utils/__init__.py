import os

# A Parquet file is divided into groups of rows. While Polars copies a file, it reads up to 512
# groups ahead of what it has written, and with fifteen years of sales that took 3.6 GB of RAM.
# With 4 groups, the same copy takes 0.5 GB and just as long.
#
# We set the limit here because all our blocks import something from this folder. If you prefer
# another value, export the variable in your terminal: setdefault() keeps the one you chose.
os.environ.setdefault("POLARS_ROW_GROUP_PREFETCH_SIZE", "4")
