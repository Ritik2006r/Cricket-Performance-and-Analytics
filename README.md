# Cricket Performance and Analytics

An end-to-end cricket analytics project using Cricsheet IPL ball-by-ball JSON data, PySpark, Delta Lake (Bronze/Silver/Gold), and Streamlit/Power BI.

## Architecture
1. **Extract:** Download public IPL JSON files from [Cricsheet](https://cricsheet.org/downloads/).
2. **Store:** Keep raw JSON files in a Databricks Unity Catalog Volume.
3. **Transform:** Run the Databricks notebook to create Bronze, Silver and Gold Delta tables.
4. **Visualize:** Use the exported Gold CSV files in Streamlit or connect Power BI to the Gold output folders.

## Repository structure
- `data_extraction/download_cricsheet.py` — downloads and extracts IPL JSON files.
- `databricks/Cricket_Performance_Analytics.py` — Databricks notebook source for the complete ETL.
- `dashboard/app.py` — Streamlit dashboard for exported Gold CSV files.
- `requirements.txt` — local Python dependencies.

## 1. Download raw data
Run locally:
```bash
python data_extraction/download_cricsheet.py --output data/raw
```
Upload the extracted JSON files to your Databricks Volume, for example:
`/Volumes/workspace/default/aacp_volume/raw/ipl_json`

## 2. Run Databricks ETL
1. Import `databricks/Cricket_Performance_Analytics.py` into your Databricks workspace as a Python notebook.
2. Set `RAW_BASE` and `OUTPUT_BASE` in the first cell to your Volume paths.
3. Run all cells. The notebook creates Delta tables and CSV exports for batter, bowler, team and match analytics.

Default paths used in the notebook:
- Raw: `/Volumes/workspace/default/aacp_volume/raw/ipl_json`
- Gold exports: `/Volumes/workspace/default/aacp_volume/powerbi`

## 3. Run Streamlit dashboard
Download the Gold CSV exports from Databricks into `data/gold/`, keeping these filenames:
- `batter_stats.csv`
- `bowler_stats.csv`
- `team_stats.csv`
- `match_results.csv`

Then:
```bash
pip install -r requirements.txt
streamlit run dashboard/app.py
```

The dashboard also accepts a different folder through the `GOLD_DATA_DIR` environment variable.

## 4. Power BI
In Power BI Desktop, choose **Get Data → Text/CSV** and import the Gold CSV files. Build visuals such as:
- Top run scorers and batting strike rate
- Top wicket takers and bowling economy
- Team wins and runs scored
- Match results and toss trends

## Data and attribution
Cricsheet provides ball-by-ball cricket data. Review its [downloads page](https://cricsheet.org/downloads/) and [documentation](https://cricsheet.org/). Cite Cricsheet in your report and follow its current data-use terms. Dataset coverage depends on the files downloaded.

## Notes
- This is a reproducible starter implementation; validate the dataset columns and results against your chosen Cricsheet release.
- The Streamlit dashboard reads CSV exports. It does not connect directly to Databricks.
- Do not commit large raw datasets or credentials to GitHub.
