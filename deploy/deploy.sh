#!/bin/bash
# Deploys lookupx to a dedicated EC2 instance in the existing clear-prod VPC,
# using the current .env, with no changes to the RDS cluster or its security
# group. Idempotent: safe to re-run.
#
# Access model: the instance has NO public IP. Inbound 22/443 are allowed
# only from the existing jumphost and VPN security groups. This script
# configures the instance over AWS SSM (control-plane, not the VPC network),
# so it does not need VPN/jumphost access to run — but a human still needs
# VPN/jumphost access to actually open the admin UI or SSH in afterwards.
#
# Usage: ./deploy/deploy.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
export AWS_DEFAULT_REGION=us-east-1
REGION=us-east-1

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
VPC_ID="vpc-0789e762"
SUBNET_ID="subnet-52671668"          # service-prod: same private app-tier subnet as clearServiceProd*
JUMPHOST_SG="sg-fe56319a"            # launch-wizard-2, attached to jumphost-prod (i-faf5ed00)
VPN_SG="sg-0417a4e5a79523860"        # sg_infra_prod_vpn01
INSTANCE_TYPE="r4.large"          # subnet-52671668's AZ (us-east-1e) has no Graviton/current-gen capacity
KEY_NAME="lookupx-prod"
SG_NAME="lookupx-prod-sg"
ROLE_NAME="lookupx-prod-role"
PROFILE_NAME="lookupx-prod-profile"
BUCKET="lookupx-deploy-${ACCOUNT_ID}-${REGION}"
TAG_NAME="lookupx-prod"
KEY_FILE="./deploy/${KEY_NAME}.pem"

log() { printf '\n==> %s\n' "$*"; }

# ---------------------------------------------------------------------------
# 1. Build the linux/arm64 binary (r7g = Graviton)
# ---------------------------------------------------------------------------
log "Building linux/amd64 binary"
BUILD_DIR=$(mktemp -d)
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "${BUILD_DIR}/lookupx" ./cmd/lookupx

# ---------------------------------------------------------------------------
# 2. S3 bucket for the deploy bundle (private, no public access)
# ---------------------------------------------------------------------------
log "Ensuring S3 bucket s3://${BUCKET}"
if ! aws s3api head-bucket --bucket "${BUCKET}" 2>/dev/null; then
    aws s3api create-bucket --bucket "${BUCKET}" --region "${REGION}"
    aws s3api put-public-access-block --bucket "${BUCKET}" --public-access-block-configuration \
        BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
    aws s3api put-bucket-encryption --bucket "${BUCKET}" --server-side-encryption-configuration \
        '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
fi

# ---------------------------------------------------------------------------
# 3. IAM role: SSM management + read-only access to this one bucket/prefix
# ---------------------------------------------------------------------------
log "Ensuring IAM role ${ROLE_NAME}"
if ! aws iam get-role --role-name "${ROLE_NAME}" >/dev/null 2>&1; then
    aws iam create-role --role-name "${ROLE_NAME}" --assume-role-policy-document '{
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": "ec2.amazonaws.com"}, "Action": "sts:AssumeRole"}]
    }' >/dev/null
    aws iam attach-role-policy --role-name "${ROLE_NAME}" \
        --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
    aws iam put-role-policy --role-name "${ROLE_NAME}" --policy-name lookupx-deploy-bucket-read --policy-document "{
        \"Version\": \"2012-10-17\",
        \"Statement\": [{\"Effect\": \"Allow\", \"Action\": [\"s3:GetObject\"], \"Resource\": \"arn:aws:s3:::${BUCKET}/lookupx/*\"}]
    }" >/dev/null
fi

log "Ensuring instance profile ${PROFILE_NAME}"
if ! aws iam get-instance-profile --instance-profile-name "${PROFILE_NAME}" >/dev/null 2>&1; then
    aws iam create-instance-profile --instance-profile-name "${PROFILE_NAME}" >/dev/null
    aws iam add-role-to-instance-profile --instance-profile-name "${PROFILE_NAME}" --role-name "${ROLE_NAME}"
    log "Waiting for instance profile propagation"
    sleep 15
fi

# ---------------------------------------------------------------------------
# 4. SSH key pair (for human access via jumphost/VPN; not used by this script)
# ---------------------------------------------------------------------------
if ! aws ec2 describe-key-pairs --key-names "${KEY_NAME}" >/dev/null 2>&1; then
    log "Creating SSH key pair ${KEY_NAME}"
    aws ec2 create-key-pair --key-name "${KEY_NAME}" --query 'KeyMaterial' --output text > "${KEY_FILE}"
    chmod 600 "${KEY_FILE}"
else
    log "Key pair ${KEY_NAME} already exists; not recreating (private key not re-downloadable)"
fi

# ---------------------------------------------------------------------------
# 5. Security group: no public ingress at all. Only jumphost/VPN SGs may
#    reach 22/443. Default egress (all traffic) is kept so the instance can
#    reach RDS (3306), S3, and SSM outbound via the existing NAT instance.
#    RDS's own security group is never touched.
# ---------------------------------------------------------------------------
log "Ensuring security group ${SG_NAME}"
SG_ID=$(aws ec2 describe-security-groups --filters Name=group-name,Values="${SG_NAME}" Name=vpc-id,Values="${VPC_ID}" \
    --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)
if [ "${SG_ID}" = "None" ] || [ -z "${SG_ID}" ]; then
    SG_ID=$(aws ec2 create-security-group --group-name "${SG_NAME}" --vpc-id "${VPC_ID}" \
        --description "lookupx prod app server - private only, no public ingress" --query 'GroupId' --output text)
    aws ec2 authorize-security-group-ingress --group-id "${SG_ID}" --protocol tcp --port 22 \
        --source-group "${JUMPHOST_SG}" >/dev/null
    aws ec2 authorize-security-group-ingress --group-id "${SG_ID}" --protocol tcp --port 22 \
        --source-group "${VPN_SG}" >/dev/null
    aws ec2 authorize-security-group-ingress --group-id "${SG_ID}" --protocol tcp --port 443 \
        --source-group "${JUMPHOST_SG}" >/dev/null
    aws ec2 authorize-security-group-ingress --group-id "${SG_ID}" --protocol tcp --port 443 \
        --source-group "${VPN_SG}" >/dev/null
fi
log "Security group: ${SG_ID}"

# ---------------------------------------------------------------------------
# 6. Launch (or reuse) the instance. This has to happen before .env is
#    written below, because FH_ALLOWED_HOSTS needs the instance's private IP
#    (nginx forwards the browser's original Host header unchanged, so the
#    allow-list must include the address people actually browse to, not
#    just loopback).
# ---------------------------------------------------------------------------
INSTANCE_ID=$(aws ec2 describe-instances \
    --filters "Name=tag:Name,Values=${TAG_NAME}" "Name=instance-state-name,Values=pending,running" \
    --query 'Reservations[0].Instances[0].InstanceId' --output text 2>/dev/null || true)

if [ "${INSTANCE_ID}" = "None" ] || [ -z "${INSTANCE_ID}" ]; then
    log "Resolving latest Amazon Linux 2023 x86_64 AMI"
    AMI_ID=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
        --query 'Parameter.Value' --output text)

    log "Launching ${INSTANCE_TYPE} in ${SUBNET_ID} (no public IP)"
    INSTANCE_ID=$(aws ec2 run-instances \
        --image-id "${AMI_ID}" \
        --instance-type "${INSTANCE_TYPE}" \
        --key-name "${KEY_NAME}" \
        --subnet-id "${SUBNET_ID}" \
        --security-group-ids "${SG_ID}" \
        --no-associate-public-ip-address \
        --iam-instance-profile Name="${PROFILE_NAME}" \
        --block-device-mappings '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":100,"VolumeType":"gp3","Throughput":250,"Iops":3000,"DeleteOnTermination":true,"Encrypted":true}}]' \
        --metadata-options HttpTokens=required,HttpEndpoint=enabled \
        --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${TAG_NAME}},{Key=Product,Value=lookupx},{Key=Environment,Value=Production}]" \
        --query 'Instances[0].InstanceId' --output text)
else
    log "Reusing existing instance ${INSTANCE_ID}"
fi
log "Instance: ${INSTANCE_ID}"

log "Waiting for instance to reach running state"
aws ec2 wait instance-running --instance-ids "${INSTANCE_ID}"

PRIVATE_IP=$(aws ec2 describe-instances --instance-ids "${INSTANCE_ID}" \
    --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)

# ---------------------------------------------------------------------------
# 7. Prepare the deploy copy of .env: keep the committed API key/session
#    secret, bootstrap an admin account, and point the app at the local
#    nginx TLS proxy.
# ---------------------------------------------------------------------------
log "Preparing .env for first deploy"
ADMIN_USER="admin"
ADMIN_PASS=$(openssl rand -base64 24 | tr -d '/+=' | cut -c1-24)

cp .env "${BUILD_DIR}/env"
# Strip any prior bootstrap lines, then append this deploy's values.
sed -i '/^LOOKUPX_ADMIN_USERNAME=/d;/^LOOKUPX_ADMIN_PASSWORD=/d;/^LOOKUPX_SESSION_TRUSTED_PROXIES=/d;/^FH_ALLOWED_HOSTS=/d' "${BUILD_DIR}/env"
{
    echo "LOOKUPX_ADMIN_USERNAME=${ADMIN_USER}"
    echo "LOOKUPX_ADMIN_PASSWORD=${ADMIN_PASS}"
    echo "LOOKUPX_SESSION_TRUSTED_PROXIES=127.0.0.1"
    echo "FH_ALLOWED_HOSTS=localhost,127.0.0.1,${PRIVATE_IP}"
} >> "${BUILD_DIR}/env"
# The BCL builds every index from MYSQL_DSN and falls back to 127.0.0.1:3306
# when it is unset. Local .env keeps the RDS DSN commented out (so local runs
# don't hit prod); activate it in the deploy copy only, and refuse to ship a
# config that would leave the server without its RDS source.
if ! grep -q '^MYSQL_DSN=' "${BUILD_DIR}/env"; then
    sed -i 's/^#[[:space:]]*MYSQL_DSN=/MYSQL_DSN=/' "${BUILD_DIR}/env"
fi
if ! grep -q '^MYSQL_DSN=.*rds\.amazonaws\.com' "${BUILD_DIR}/env"; then
    echo "Deploy .env has no RDS MYSQL_DSN; refusing to deploy (indexes would rebuild against 127.0.0.1)." >&2
    exit 1
fi

log "Packaging web/ (admin UI static assets)"
tar -C . -czf "${BUILD_DIR}/web.tar.gz" web

log "Uploading bundle to s3://${BUCKET}/lookupx/"
aws s3 cp "${BUILD_DIR}/lookupx" "s3://${BUCKET}/lookupx/lookupx"
aws s3 cp "${BUILD_DIR}/env" "s3://${BUCKET}/lookupx/env"
aws s3 cp "${BUILD_DIR}/web.tar.gz" "s3://${BUCKET}/lookupx/web.tar.gz"
aws s3 cp "./deploy/install.sh" "s3://${BUCKET}/lookupx/install.sh"

log "Waiting for SSM agent to come online (can take ~1-2 min on first boot)"
for i in $(seq 1 30); do
    STATUS=$(aws ssm describe-instance-information \
        --filters "Key=InstanceIds,Values=${INSTANCE_ID}" \
        --query 'InstanceInformationList[0].PingStatus' --output text 2>/dev/null || true)
    [ "${STATUS}" = "Online" ] && break
    sleep 10
done
if [ "${STATUS}" != "Online" ]; then
    echo "SSM agent never came online. Check the NAT instance (i-364b51cc) is running and the instance has egress." >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 8. Run the install over SSM (no VPN/jumphost needed from here)
# ---------------------------------------------------------------------------
log "Running install.sh on the instance via SSM"
CMD_ID=$(aws ssm send-command \
    --instance-ids "${INSTANCE_ID}" \
    --document-name "AWS-RunShellScript" \
    --comment "lookupx first deploy" \
    --parameters "{\"commands\":[\"aws s3 cp s3://${BUCKET}/lookupx/install.sh /tmp/install.sh\",\"chmod +x /tmp/install.sh\",\"/tmp/install.sh ${BUCKET}\"]}" \
    --query 'Command.CommandId' --output text)

log "Waiting for install to finish"
for i in $(seq 1 30); do
    CMD_STATUS=$(aws ssm get-command-invocation --command-id "${CMD_ID}" --instance-id "${INSTANCE_ID}" \
        --query 'Status' --output text 2>/dev/null || echo "Pending")
    case "${CMD_STATUS}" in
        Success|Failed|Cancelled|TimedOut) break ;;
    esac
    sleep 10
done

aws ssm get-command-invocation --command-id "${CMD_ID}" --instance-id "${INSTANCE_ID}" \
    --query 'StandardOutputContent' --output text
echo "--- stderr ---"
aws ssm get-command-invocation --command-id "${CMD_ID}" --instance-id "${INSTANCE_ID}" \
    --query 'StandardErrorContent' --output text

if [ "${CMD_STATUS}" != "Success" ]; then
    echo "Install did not succeed (status: ${CMD_STATUS}). See output above." >&2
    exit 1
fi

rm -rf "${BUILD_DIR}"

cat <<SUMMARY

============================================================
 lookupx deployed
============================================================
Instance:      ${INSTANCE_ID}  (${INSTANCE_TYPE}, no public IP)
Private IP:    ${PRIVATE_IP}
Subnet/VPC:    ${SUBNET_ID} / ${VPC_ID}  (same tier as clearServiceProd*)
Security grp:  ${SG_ID}  (22/443 inbound only from jumphost + VPN SGs)
RDS:           unchanged — reads CLEAR_DSN from the deployed .env as-is

Reach it (you're on VPN or via the jumphost):
  Admin UI:  https://${PRIVATE_IP}/        (self-signed cert — expect a browser warning)
  SSH:       ssh -i ${KEY_FILE} ec2-user@${PRIVATE_IP}

Admin login:
  Username:  ${ADMIN_USER}
  Password:  ${ADMIN_PASS}

(The API key and session secret already in .env were kept as-is.)

Next steps before wider rollout:
  - Replace the self-signed cert with a real one (nginx config at
    /etc/nginx/conf.d/lookupx.conf on the instance).
  - Add a read replica in another AZ + a load balancer for HA.
  - Move secrets (.env values) into Secrets Manager/SSM Parameter Store.
SUMMARY
