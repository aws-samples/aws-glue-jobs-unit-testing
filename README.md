# aws-glue-jobs-unit-testing

This demo illustrates the execution of PyTest unit test cases for AWS Glue jobs in AWS CodePipeline using AWS CodeBuild projects. The solution involves using the container image in Public ECR gallery as the runtime environment for executing the test case in AWS CodeBuild project. The [aws-glue-libs](https://gallery.ecr.aws/glue/aws-glue-libs) Public ECR repository contains images for each supported AWS Glue version. This sample uses the AWS Glue 4.0 image, `glue_libs_4.0.0_image_01`.

AWS services used for the CI/CD portion in the solution:

- [AWS Glue](https://aws.amazon.com/glue/)
- [AWS CodePipeline](https://aws.amazon.com/codepipeline/)
- [AWS CodeBuild](https://aws.amazon.com/codebuild/)
- [AWS CloudFormation](https://aws.amazon.com/cloudformation/)
- [Amazon Elastic Container Registry](https://aws.amazon.com/ecr/)
- [Amazon S3](https://aws.amazon.com/s3/)

The AWS Cloudformation template provided in this sample does not work in ap-southeast-1, af-south-1, ap-northeast-3, ap-southeast-3, me-south-1 and us-gov-east-1 AWS regions due to service limitations.

## Architecture

![Architecture Diagram](assets/architecture.png)

## Stack deployment

The cloudformation stack for setting up the pipeline can be deployed using Cloudformation page in AWS Console or using the AWS CLI as shown below

In the following commands, replace `amzn-s3-demo-bucket` with the name of your own bucket.

First, create an S3 bucket and enable versioning. AWS CodePipeline requires a versioned source bucket.

```bash
aws s3api create-bucket --bucket amzn-s3-demo-bucket --region us-east-1
aws s3api put-bucket-versioning --bucket amzn-s3-demo-bucket --versioning-configuration Status=Enabled
```

Next, zip and upload the sample AWS Glue job and its pytest test cases code to the bucket.

```bash
zip -r code.zip src/sample.py src/requirements.txt tests/* deploy/*.yml
```

```bash
aws s3 cp code.zip s3://amzn-s3-demo-bucket/
```

Trigger the cloudformation stack creation pointing to that S3 bucket zip. The `BucketName` parameter is required and has no default value. If you change `ApplicationStackName`, use 24 characters or fewer.

```bash
aws cloudformation create-stack --stack-name glue-unit-testing-pipeline --template-body file://pipeline.yml --parameters ParameterKey=ApplicationStackName,ParameterValue=glue-codepipeline-app ParameterKey=BucketName,ParameterValue=amzn-s3-demo-bucket ParameterKey=CodeZipFile,ParameterValue=code.zip ParameterKey=TestReportGroupName,ParameterValue=glue-unittest-report --capabilities CAPABILITY_NAMED_IAM --region us-east-1
```

## Run the AWS Glue job

After the pipeline finishes, the `samplejob` AWS Glue job is available. The job reads a Parquet file from the bucket, splits the `dt` date column into year, month and day, and writes the partitioned result to the same bucket.

| Job argument | Description |
| --- | --- |
| `--bucket_name` | Bucket that holds the input and output data. The template sets this to the pipeline bucket. |
| `--source_path` | Key of the input Parquet file, which must have a `dt` date column. |
| `--table_name` | Prefix for the output data. |

Upload a Parquet file to the bucket, and then start the job:

```bash
aws glue start-job-run --job-name samplejob --arguments '{"--source_path":"input/data.parquet","--table_name":"output"}' --region us-east-1
```

The job writes its logs to Amazon CloudWatch log groups whose names start with `/aws-glue/jobs/DefaultSecurityConfiguration-`. The logs are encrypted with the AWS KMS key that the pipeline stack creates.

## Clean up

Delete the application stack first, because it is deleted by using an IAM role that belongs to the pipeline stack.

```bash
aws cloudformation delete-stack --stack-name glue-codepipeline-app --region us-east-1
aws cloudformation wait stack-delete-complete --stack-name glue-codepipeline-app --region us-east-1
aws cloudformation delete-stack --stack-name glue-unit-testing-pipeline --region us-east-1
```

Then empty and delete the S3 bucket, including all object versions. Also delete the CloudWatch log groups, which the stacks don't remove. Their names start with `/aws/codebuild/glue-codepipeline-app-` and `/aws-glue/jobs/`. Deleting the pipeline stack schedules its AWS KMS key for deletion, so export any encrypted logs or data that you want to keep first.

## Components details

[deploy/template.yml](deploy/template.yml) - AWS Cloudformation template for demonstrating the deployment of AWS Glue job and related resources.

[src/sample.py](src/sample.py) - Python code for a sample AWS Glue job to transform data in parquet files in S3 bucket.

[src/requirements.txt](src/requirements.txt) - Simple text file containing AWS Glue job's dependencies for use by Python package manager Pip.

[tests/conftest.py](tests/conftest.py) - PyTest configuration for initializing Glue context and Spark session

[tests/test_sample.py](tests/test_sample.py) - PyTest test cases for the AWS Glue job [src/sample.py](src/sample.py).

[code.zip](code.zip) - Compressed ZIP file containing the `src`, `tests` and `deploy` folder.

[pipeline.yml](pipeline.yml) - AWS Cloudformation template for deploying pipeline to build, test and deploy the AWS Glue job in `src` folder.

## Security

This is sample code, for non-production usage. You should work with your security and legal teams to meet your organizational security, regulatory and compliance requirements before deployment.

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
