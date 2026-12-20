#!/usr/bin/env bash
#
# Tear down the app-stack and (optionally) the ECR repository.
#
# Usage:
#   AWS_REGION=us-east-1 deploy/teardown.sh <STACK_NAME>
#
# Environment variables:
#   AWS_REGION   AWS region (required; or configure a default region).
#   STACK_NAME   CloudFormation stack name, when no argument names it. Required: an app
#                stack from an earlier version of the deployment guide is named
#                mysql-dsql-migrator, a new one dsql-migration-toolkit.
#   ECR_REPO     ECR repository name (default: mysql-dsql-migrator).
#   DELETE_ECR   When 'true', also delete the ECR repository and its images.
#                Default 'false' (images are kept; the repo is not in the stack).
#
# A stack that does not exist in the region is not deleted: the script says so and exits
# non-zero. (The stack-delete-complete waiter takes describe-stacks' "does not exist" error
# as success, so a delete of a wrong name would otherwise look done.)
# With DELETE_ECR=true it goes on to delete the ECR repository only when CloudFormation
# lists a deleted stack of that name (it lists deleted stacks for 90 days): a name no stack
# had may be a wrong name for a stack that still runs from the repository.
#
# Route 53 records created manually are NOT removed by this script.

set -euo pipefail

STACK_NAME="${1:-${STACK_NAME:-}}"
: "${ECR_REPO:=mysql-dsql-migrator}"
: "${DELETE_ECR:=false}"

if [ -z "${STACK_NAME}" ]; then
  echo "usage: AWS_REGION=<region> deploy/teardown.sh <stack-name>" >&2
  echo "error: name the app stack to delete. An app stack from an earlier version of the" >&2
  echo "       deployment guide is named mysql-dsql-migrator; nothing was deleted." >&2
  exit 2
fi

REGION="${AWS_REGION:-$(aws configure get region || true)}"
if [ -z "${REGION}" ]; then
  echo "error: set AWS_REGION (or configure a default region)." >&2
  exit 1
fi

STACK_FOUND=true
if ! DESCRIBE_ERROR=$(aws cloudformation describe-stacks --stack-name "${STACK_NAME}" \
    --region "${REGION}" --query 'Stacks[0].StackName' --output text 2>&1 >/dev/null); then
  case "${DESCRIBE_ERROR}" in
    *"does not exist"*)
      STACK_FOUND=false ;;
    *)
      echo "${DESCRIBE_ERROR}" >&2
      echo "error: could not read stack ${STACK_NAME} in ${REGION}: nothing deleted." >&2
      exit 1 ;;
  esac
fi

if [ "${STACK_FOUND}" = "true" ]; then
  echo "==> Deleting stack ${STACK_NAME} in ${REGION}"
  aws cloudformation delete-stack --stack-name "${STACK_NAME}" --region "${REGION}"
  echo "==> Waiting for stack deletion to complete"
  aws cloudformation wait stack-delete-complete --stack-name "${STACK_NAME}" --region "${REGION}"
  echo "==> Stack deleted."
elif [ "${DELETE_ECR}" = "true" ]; then
  # JSON output applies --query to the whole listing (text output would apply it per page).
  if ! DELETED=$(aws cloudformation list-stacks --stack-status-filter DELETE_COMPLETE \
      --region "${REGION}" --output json \
      --query "StackSummaries[?StackName=='${STACK_NAME}'] | [0].StackName"); then
    echo "error: could not check whether stack ${STACK_NAME} was deleted in ${REGION}:" >&2
    echo "       nothing deleted, the ECR repository included." >&2
    exit 1
  fi
  if [ "${DELETED}" = "\"${STACK_NAME}\"" ]; then
    echo "==> Stack ${STACK_NAME} in ${REGION} was already deleted: no stack deleted."
  else
    echo "error: stack ${STACK_NAME} not found in ${REGION}, and no stack of that name was deleted" >&2
    echo "       there in the last 90 days: nothing deleted, the ECR repository included." >&2
    echo "       Check the stack name and AWS_REGION. An app stack from an earlier version of" >&2
    echo "       the deployment guide is named mysql-dsql-migrator." >&2
    echo "       If the stack was deleted more than 90 days ago, delete the repository with:" >&2
    echo "       aws ecr delete-repository --repository-name ${ECR_REPO} --force --region ${REGION}" >&2
    exit 1
  fi
else
  echo "error: stack ${STACK_NAME} not found in ${REGION}: nothing deleted." >&2
  echo "       Check the stack name and AWS_REGION. An app stack from an earlier version of" >&2
  echo "       the deployment guide is named mysql-dsql-migrator." >&2
  exit 1
fi

if [ "${DELETE_ECR}" = "true" ]; then
  echo "==> Deleting ECR repository ${ECR_REPO} (and all images)"
  aws ecr delete-repository --repository-name "${ECR_REPO}" --force --region "${REGION}"
  echo "==> ECR repository deleted."
else
  echo "==> Keeping ECR repository ${ECR_REPO} (set DELETE_ECR=true to remove)."
fi
