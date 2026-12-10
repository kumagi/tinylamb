#!/usr/bin/env bash
# Run on the target machine, inside the tinylamb checkout.
set -euo pipefail
umask 077
app=$(cd "$(dirname "$0")" && pwd)
state=${CLOUD_STATE:-"$HOME/.local/share/tinylamb-cloud"}
address=${CLOUD_ADDRESS:-$(tailscale ip -4)}
emu=${AWS_EMULATOR_BIN:-"$HOME/s3poc/root/opt/aws-emulator/bin/aws-emulator"}
engine=${TINYLAMB_SERVER:-"${app%/cloud}/build/tinylamb_server"}
pgbin=${PG_BIN:-$(pg_config --bindir)}
units="$HOME/.config/systemd/user"
test -x "$emu" && test -x "$engine" && test -x "$pgbin/initdb"
mkdir -p "$state"/{work,socket} "$units"
chmod 700 "$state" "$state/socket"
python3 -m venv "$state/venv"
"$state/venv/bin/pip" -q install -r "$app/requirements.txt"
# Link the maintenance command against the same checkout and storage libraries
# as the selected server (the server executable normally lives in build/).
build=$(dirname "$engine")
repo=$(dirname "$build")
optional_libs=()
for lib in zstd re2; do
  if printf 'int main() { return 0; }\n' | "${CXX:-c++}" -x c++ - -o /dev/null "-l$lib" 2>/dev/null; then
    optional_libs+=("-l$lib")
  fi
done
"${CXX:-c++}" -std=c++20 -I"$repo" "$app/checkpoint.cpp" -o "$state/checkpoint.new" \
  -Wl,--start-group "$build"/libtinylamb_{database,table,index,page,type,common,expression,executor}.a \
  -Wl,--end-group "${optional_libs[@]}" $("${LLVM_CONFIG:-llvm-config}" --libfiles 2>/dev/null || true) -pthread
mv "$state/checkpoint.new" "$state/checkpoint"
if [[ ! -s "$state/password" ]]; then openssl rand -hex 24 > "$state/password"; fi
host_short=$(hostname -s)
need_cert=0
if [[ ! -s "$state/tls.crt" || ! -s "$state/tls.key" ]]; then
  need_cert=1
else
  san=$(openssl x509 -in "$state/tls.crt" -noout -ext subjectAltName 2>/dev/null \
    | tr ',' '\n' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//' || true)
  if ! grep -Fxq "IP Address:$address" <<<"$san" \
    || ! grep -Fxq "DNS:$host_short" <<<"$san" \
    || ! openssl x509 -in "$state/tls.crt" -noout -checkend 0 >/dev/null 2>&1; then
    need_cert=1
  fi
fi
if [[ "$need_cert" -eq 1 ]]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=tinylamb-cloud" \
    -addext "subjectAltName=IP:$address,DNS:$host_short" -addext "basicConstraints=critical,CA:TRUE" \
    -keyout "$state/tls.key" -out "$state/tls.crt" 2>/dev/null
fi
if [[ ! -f "$state/postgres/PG_VERSION" ]]; then
  "$pgbin/initdb" -D "$state/postgres" --auth-local=peer --auth-host=reject >/dev/null
fi
cat > "$units/tinylamb-cloud-postgres.service" <<EOF
[Unit]
Description=Tinylamb Cloud private PostgreSQL catalog
[Service]
ExecStart="$pgbin/postgres" -D "$state/postgres" -k "$state/socket" -p 15433 -c listen_addresses=
Restart=on-failure
[Install]
WantedBy=default.target
EOF
cat > "$units/tinylamb-cloud-emulator.service" <<EOF
[Unit]
Description=Tinylamb Cloud AWS Emulator
[Service]
ExecStart="$emu" -b $address -p 9397 -a on -t off
Restart=on-failure
[Install]
WantedBy=default.target
EOF
cat > "$units/tinylamb-cloud.service" <<EOF
[Unit]
Description=Tinylamb Cloud console and PostgreSQL gateway
After=tinylamb-cloud-postgres.service tinylamb-cloud-emulator.service
PartOf=tinylamb-cloud-emulator.service
Requires=tinylamb-cloud-postgres.service tinylamb-cloud-emulator.service
[Service]
Environment="CLOUD_STATE=$state" "CLOUD_ADDRESS=$address" "CONTROL_DSN=host=$state/socket port=15433 dbname=postgres"
Environment="CLOUD_WORK=$state/work" "TINYLAMB_SERVER=$engine"
Environment="AWS_ENDPOINT_URL=https://$address:9397" "AWS_CA_BUNDLE=$HOME/.aws/emulator/9397/ca.pem" "AWS_CONFIG_FILE=$HOME/.aws/emulator/9397/config" "AWS_SHARED_CREDENTIALS_FILE=$HOME/.aws/emulator/9397/emulator_credentials" "AWS_EC2_METADATA_DISABLED=true"
ExecStart="$state/venv/bin/python" "$app/service.py"
Restart=on-failure
RestartSec=3
UMask=0077
[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now tinylamb-cloud-{postgres,emulator}.service
systemctl --user enable tinylamb-cloud.service
systemctl --user restart tinylamb-cloud.service
