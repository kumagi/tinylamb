#!/usr/bin/env bash
# Refresh the client profile after the emulator has issued new run credentials.
# Usage: ./cloud/client.sh [SSH destination]
set -euo pipefail
umask 077
host=${1:-strobo}
if [[ -z "$host" || "$host" == -* || "$host" == *".."* || ! "$host" =~ ^[A-Za-z0-9][A-Za-z0-9._@:-]*$ ]]; then
  echo "error: invalid SSH destination: $host" >&2
  exit 1
fi
profile="${XDG_CONFIG_HOME:-$HOME/.config}/tinylamb-cloud/$host"
mkdir -p "$profile"
chmod 700 "$profile"
for file in password tls.crt; do
  scp -q -- "$host:.local/share/tinylamb-cloud/$file" "$profile/$file"
done
for file in emulator_credentials ca.pem; do
  scp -q -- "$host:.aws/emulator/9397/$file" "$profile/$file"
done
address=$(ssh -- "$host" 'tailscale ip -4')
if [[ "$address" == *$'\n'* || ! "$address" =~ ^([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})$ ]] \
  || (( 10#${BASH_REMATCH[1]} > 255 || 10#${BASH_REMATCH[2]} > 255 || 10#${BASH_REMATCH[3]} > 255 || 10#${BASH_REMATCH[4]} > 255 )); then
  echo "error: invalid IPv4 address returned by remote host: $address" >&2
  exit 1
fi
cat > "$profile/env" <<EOF
export CLOUD_URL="https://$address:9443"
export CLOUD_CERT="$profile/tls.crt"
export CLOUD_PASSWORD_FILE="$profile/password"
export PGSSLROOTCERT="$profile/tls.crt"
export PGSSLMODE=verify-full
export PGHOST="$address"
export PGPORT=15432
export PGUSER=cloud
export PGPASSFILE="$profile/pgpass"
export AWS_ENDPOINT_URL="https://$address:9397"
export AWS_DEFAULT_REGION=us-east-1
export AWS_SHARED_CREDENTIALS_FILE="$profile/emulator_credentials"
export AWS_CA_BUNDLE="$profile/ca.pem"
export AWS_EC2_METADATA_DISABLED=true
EOF
printf '%s:15432:*:cloud:%s\n' "$address" "$(cat "$profile/password")" > "$profile/pgpass"
echo "Client profile: $profile/env"
