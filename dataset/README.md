# CommonCrawl WET Dataset Downloader

This notebook downloads a sampled set of CommonCrawl WET files, extracts the compressed archives, removes the `.gz` files, and renames the extracted results to the `data-{id}` naming scheme used by the MapReduce pipeline.

## What This Notebook Does

The notebook reads file paths from `wet.paths`, selects a random sample, downloads the matching WET archives from CommonCrawl, extracts each file, deletes the compressed copy, and renames the extracted text file to a stable `data-*` name based on its position in `wet.paths`.

The processed files are written to the shared `../Data` directory so they can be consumed by the Hadoop pipeline in `MapReducePipeline/`.

## Repository Layout

- `download_common_crawl.ipynb` is the executable notebook.
- `wet.paths` is the source list of CommonCrawl WET archive paths.

The downloaded data is intentionally kept outside the repository folder in `../Data` so the repo stays lightweight.

## Requirements

- Python 3 with notebook support.
- `requests`
- `tqdm`
- Internet access to `https://data.commoncrawl.org/`

## Setup

1. Open the notebook in VS Code or Jupyter.
2. Make sure `wet.paths` is available in the same folder as the notebook.
3. Create or confirm the target directory used by the notebook, which is `../Data` relative to this folder.
4. Install the Python packages if they are not already available.

## How To Run

Run the notebook cells from top to bottom:

1. Configure the download parameters, including the number of files to sample.
2. Download the selected WET archives.
3. Extract the `.gz` files.
4. Delete the compressed archives after extraction.
5. Rename the extracted files to `data-{id}`.
6. Review the final file list and total size.

## Output

After the notebook finishes, the downloaded WET files should be available in `../Data`. Those files are the input dataset for the Hadoop text analytics pipeline.

## Notes

- The notebook is designed to be reproducible by seeding the random sample.
- The dataset is large, so it should not be committed to Git.
- If you change the sample size, the output directory will contain a different subset of CommonCrawl files.