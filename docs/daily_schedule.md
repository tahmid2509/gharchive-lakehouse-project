# The daily schedule

The files of GH Archive are from 2024, but the pipeline can work like a live one: every day it receives one more day of data.

**It is switched off.** Nothing is copied and no Job starts by itself until you do the steps on this page.

## What happens every day

| Time in Dhaka | Where | What |
|---|---|---|
| 06:17 | GitHub Actions, [`load_files.yml`](../.github/workflows/load_files.yml) | Looks for the oldest day between your two dates that is not complete in S3, and copies its missing files. A complete day has 24 files |
| 08:00 | Databricks, the Job [`gharchive_new_days`](../resources/gharchive_new_days.job.yml) | Finds the new files in S3 and loads them into Bronze. Then it runs Silver, Gold and the final audit for that day |

The two parts do not know about each other. Databricks looks at the files in S3 and not at the clock, so when GitHub is late, the day is processed one day later and nothing is lost.

When every day up to your last date is there, both parts find nothing to do and end without an error.

## Before you switch it on

- **The dashboard has no date filter.** Its totals include every day in the Gold tables. After the first new day they no longer match the pictures and numbers in the README, which are for 1 to 7 February 2024.
- **It uses storage and compute.** One day is about 1.4 to 2.9 GB in S3. The free edition of Databricks has a daily limit for compute. When the limit is reached, the run stops, and the next run takes the same day again.
- **Databricks must be able to read the bucket.** In Databricks, open **Catalog**, then **Connect**, **External Locations**, and your location, and click **Test connection**. Until this works, the Job prints the S3 error and goes on with the data it already has.

## Setup 1: let GitHub write to the bucket

GitHub needs a permission in AWS, but no key. For each run, GitHub gives the run a signed proof that says which repository and which branch it belongs to. AWS checks the proof and gives back a login that ends after one hour. There is no password that could be stolen or that has to be renewed.

You do this once.

### 1. Tell AWS about GitHub

1. Open the AWS console, then **IAM**, **Identity providers**, **Add provider**.
2. Choose **OpenID Connect**.
3. Provider URL: `https://token.actions.githubusercontent.com`
4. Audience: `sts.amazonaws.com`
5. Click **Add provider**.

### 2. Create a role that only this repository can use

1. In **IAM**, open **Roles**, then **Create role**, and choose **Custom trust policy**.
2. Replace the text with the following. Write your 12-digit AWS account number in place of `ACCOUNT_NUMBER`.

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Principal": {
           "Federated": "arn:aws:iam::ACCOUNT_NUMBER:oidc-provider/token.actions.githubusercontent.com"
         },
         "Action": "sts:AssumeRoleWithWebIdentity",
         "Condition": {
           "StringEquals": {
             "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
             "token.actions.githubusercontent.com:sub": "repo:tahmid2509@249119148/gharchive-lakehouse-project@1508527467:ref:refs/heads/main"
           }
         }
       }
     ]
   }
   ```

3. Click **Next** twice, without choosing a permission. Name the role `gharchive-github-loader` and click **Create role**.

The line with `sub` is the lock. It names this repository and its `main` branch, so a copy of the repository, another branch or a pull request cannot use the role. The two numbers are the GitHub IDs of the owner and of the repository. GitHub adds them for repositories created after 15 July 2026. If you use a copy of this project, get your own numbers from `https://api.github.com/repos/OWNER/REPOSITORY`: `owner.id` and `id`. For an older repository, leave out both `@` signs and the numbers. Also write the name of your bucket into the policy of step 3 and into `DEFAULT_BUCKET` in `src/ingestion/ingest_to_s3.py`.

### 3. Give the role the permission to add files

1. Open the new role, then **Add permissions**, **Create inline policy**, **JSON**.
2. Replace the text with this:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": "s3:ListBucket",
         "Resource": "arn:aws:s3:::tahmid-gharchive-lakehouse"
       },
       {
         "Effect": "Allow",
         "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
         "Resource": "arn:aws:s3:::tahmid-gharchive-lakehouse/raw/github/*"
       }
     ]
   }
   ```

3. Click **Next**, name it `add-raw-files`, and click **Create policy**.

The role can see the file names and write files under `raw/github/`. It cannot open or delete a file, and it cannot use any other part of your AWS account.

### 4. Tell GitHub the name of the role

1. On the page of the role in AWS, copy the **ARN**. It starts with `arn:aws:iam::`.
2. In this repository on GitHub, open **Settings**, **Secrets and variables**, **Actions**, **New repository secret**.
3. Name: `AWS_ROLE_ARN`. Secret: the ARN.

The ARN is not a password. It is stored as a secret only so that your account number does not appear in the public log.

If your bucket is not in the region `us-east-1`, also add a **variable** with the name `AWS_REGION` and your region, for example `ap-south-1`.

### 5. Test it without new data

1. Open **Actions**, **Load files into S3**, **Run workflow**.
2. Enter `2024-02-01` as the first day, leave the last day blank, and click **Run workflow**.

If the files of that day are still in your bucket, the log ends with `All files of these days are already in S3. Nothing to do.` This proves that the login and the permission to list files work, and nothing was copied.

| Error in the log | Where to look |
|---|---|
| `Not authorized to perform sts:AssumeRoleWithWebIdentity` | Step 2: the account number or the line with `sub` |
| `AccessDenied` for `ListObjectsV2` | Step 3: the name of the bucket in the first part |
| `AccessDenied` for `PutObject` | Step 3: the path in the second part |

## Setup 2: switch on the daily runs

**GitHub.** Open **Settings**, **Secrets and variables**, **Actions**, **Variables**, and add two variables:

| Name | Meaning | Example |
|---|---|---|
| `LOAD_FROM` | The first day you want | `2024-02-08` |
| `LOAD_UNTIL` | The last day you want, included. Nothing after it is copied | `2024-02-29` |

Days that are already in S3 are passed over, so the first date can stay the same all the time. Only 2024 is accepted.

**Databricks.** In [`resources/gharchive_new_days.job.yml`](../resources/gharchive_new_days.job.yml), change `pause_status: PAUSED` to `pause_status: UNPAUSED`. Merge the change, pull `main` in the Git folder, and press **Deploy**.

A change that you make only in Databricks is replaced by the next deployment. So the file is the place to switch the schedule on and off.

## Copy more than one day

Use the button from step 5 with a first and a last day. Files that are already there are skipped. A run is stopped after 55 minutes, because the login ends after one hour. If the days did not all fit, start it again with the same dates.

Databricks takes at most three days per run, oldest first. The parameter `max_days` changes this.

## Watch it

- **GitHub.** The page **Actions** shows every run. A day without your two variables shows as skipped.
- **Databricks.** You get an email when the Job fails. An S3 error does not fail the Job, so look at the run log from time to time:

  ```sql
  SELECT run_started_at, status, files_loaded, dates_loaded, open_days_left, error_message
  FROM github_lakehouse.audit.bronze_pipeline_runs
  ORDER BY run_started_at DESC
  LIMIT 10;
  ```

- GitHub switches off the daily run of a public repository after 60 days without any activity in it. It can be switched on again on the page **Actions**.

## Switch it off

- **GitHub.** Delete the variable `LOAD_UNTIL`. The button still works.
- **Databricks.** Change `UNPAUSED` back to `PAUSED` and deploy.

To take away the access of GitHub completely, delete the role `gharchive-github-loader` in AWS.
