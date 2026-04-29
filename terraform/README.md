# Terraform Infrastructure

Provisions the AWS infrastructure for the UN Agri Commodity Pipeline.

## Resources

- S3 bucket with versioning and public access blocked (data lake)
- Medallion folder structure (bronze/, silver/, gold/)
- IAM role and policy for pipeline execution

## Usage

```bash
terraform init
terraform plan
terraform apply
```

## Variables

| Variable | Description | Default |
|---|---|---|
| aws_region | AWS region | eu-west-1 |
| bucket_name | S3 bucket name | un-agri-commodity-data-lake |
| environment | Environment | dev |
| project_name | Project name | un-agri-commodity |