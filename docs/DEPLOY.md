# Deploying to AWS (optional)

ScaleSearch runs fully on a laptop. EC2 and S3 are paid AWS services: free-tier terms vary by
account, so check the Billing console, set a budget alert, and terminate the instance after a demo.

*These steps have not been run against a real AWS account. The S3 code is tested against moto.*

## EC2

1. Launch an Ubuntu 24.04 `t3.micro`. In its security group allow **SSH from your IP only**.
   Do not open port 8000: the API has no authentication.
2. On the instance:

   ```bash
   sudo apt update && sudo apt install -y docker.io docker-compose-v2 git
   git clone <your repository URL> scalesearch && cd scalesearch
   sudo docker compose up --build -d
   ```
3. From your computer, open a tunnel and browse to <http://localhost:8000>:

   ```bash
   ssh -L 8000:localhost:8000 ubuntu@<instance address>
   ```
4. Benchmark there with `sudo docker compose run --rm bench --logs 10000`. Expect far lower
   numbers than on a laptop: a micro instance has 2 shared vCPUs and 1 GB of memory.

## S3 backups

1. Create a private bucket.
2. Attach an IAM role to the instance with `s3:PutObject` and `s3:GetObject` on
   `arn:aws:s3:::<bucket>/wal/*`, and `s3:ListBucket` on `arn:aws:s3:::<bucket>`.
   Do not put access keys in files.
3. Set the instance's metadata **hop limit to 2**, or containers cannot read the role:

   ```bash
   aws ec2 modify-instance-metadata-options --instance-id <id> --http-put-response-hop-limit 2 --http-tokens required
   ```
4. Start with backups on:

   ```bash
   sudo S3_BUCKET=<bucket> S3_INTERVAL=3600 AWS_DEFAULT_REGION=<region> docker compose up -d
   ```

Each worker uploads a gzip of its whole WAL every interval, if it changed. A worker that starts
with **no** WAL file restores its newest snapshot. Logs written after that snapshot are not in it.
Snapshots are never deleted, so add an S3 lifecycle rule to expire old ones.
