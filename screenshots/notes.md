# Spark UI screenshots

We opened the Spark UI from Colab with ngrok (port 4040).

## spark_ui_jobs_list.jpg: Jobs tab

- The application "Bike Sharing Project" ran for 34 minutes and finished 360 jobs.
- Every action (`show`, `count`, `write`, model training...) creates a job.
- For each job the table shows when it started, how long it took, and how many stages and tasks succeeded.
- "skipped" stages are stages whose result Spark already had (for example a shuffle output that it could reuse), so it did not run them again.

## spark_ui_job_358_details.jpg: details of job 358

- Status SUCCEEDED, duration 0.1 s, 1 stage, 1 task.
- The job is linked to SQL query 78, so we can open its plan in the SQL / DataFrame tab.
- Input 1129.6 KiB: Spark read the whole `hour.csv` file (about 1.1 MB).
- Shuffle write 1574 B: the stage wrote a small partial result for the next stage (for example the partial sums of a `GROUP BY`).

Note: these screenshots are from the first version of the notebook, where jobs had no names.
In the current version every job has a clear description (for example `Part 2 - train GBT (100 iterations, depth 6)`).
