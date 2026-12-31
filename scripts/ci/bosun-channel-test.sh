#!/bin/sh
#
# Tests bosun-channel.sh with a stub of curl that serves a channel from files, and with real signatures of a key that
# the test makes, with no network.
#
# Usage: bosun-channel-test.sh
# Exit status: 0 when every case holds, 1 otherwise.

set -eu

script="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)/bosun-channel.sh"
directory="$(mktemp -d)"
trap 'rm -rf "$directory"' EXIT
failures=0

mkdir "$directory/bin"
cat > "$directory/bin/curl" <<'STUB'
#!/bin/sh
settings="$(cat)"
case "$*" in *registry-secret* | *bearer-secret*) echo "curl stub: an argument holds a token" >&2; exit 1 ;; esac
[ "$1" = -q ] || exit 1
case " $* " in *" --max-filesize 1048576 "*) ;; *) echo "curl stub: no limit" >&2; exit 1 ;; esac
while [ "$#" -gt 1 ]; do
  [ "$1" != --output ] || output="$2"
  shift
done
channel=https://ghcr.io/v2/pithecene/bosun-channel
bearer='header = "Authorization: Bearer bearer-secret=="'
accept='header = "Accept: application/vnd.oci.image.manifest.v1+json"'
case "$1" in
  'https://ghcr.io/token?service=ghcr.io&scope=repository:pithecene/bosun-channel:pull')
    want='user = "bosun:registry-secret"' file=token ;;
  "$channel/manifests/stable")
    want="$bearer" file=manifest
    printf '%s\n' "$settings" | grep -Fqx "$accept" || { echo "curl stub: no Accept header" >&2; exit 1; } ;;
  "$channel/blobs/sha256:"*) want="$bearer" file="${1##*/blobs/sha256:}" ;;
  *) echo "curl stub: an unexpected address: $1" >&2; exit 1 ;;
esac
printf '%s\n' "$settings" | grep -Fqx "$want" || { echo "curl stub: no credential" >&2; exit 1; }
[ -f "$STUB_FILES/$file" ] || { echo "curl stub: HTTP 403" >&2; exit 22; }
cp "$STUB_FILES/$file" "$output"
[ ! -f "$STUB_FILES/$file.fails" ] || { echo "curl stub: the transfer ended early" >&2; exit 18; }
STUB
chmod +x "$directory/bin/curl"

ssh-keygen -q -t ed25519 -N '' -C '' -f "$directory/signer"
ssh-keygen -q -t ed25519 -N '' -C '' -f "$directory/stranger"
printf 'bosun-channel %s\n' "$(cat "$directory/signer.pub")" > "$directory/signers"

sha() { openssl dgst -sha256 -r "$1" | cut -d ' ' -f 1; }
image=1111111111111111111111111111111111111111111111111111111111111111

# Writes a channel that a key signed under a namespace, and the registry's files that serve it.
serve() {
  files="$directory/files"
  rm -rf "$files"
  mkdir "$files"
  printf '%s' "$1" > "$directory/channel"
  rm -f "$directory/channel.sig"
  ssh-keygen -q -Y sign -f "$directory/$2" -n "$3" "$directory/channel" 2> /dev/null
  content="$(sha "$directory/channel")"
  signature="$(sha "$directory/channel.sig")"
  cp "$directory/channel" "$files/$content"
  cp "$directory/channel.sig" "$files/$signature"
  printf '{"token":"bearer-secret=="}' > "$files/token"
  printf '{"layers":[{"mediaType":"application/vnd.bosun.channel.v1+json","digest":"sha256:%s"},{"mediaType":"application/vnd.bosun.channel.sig.v1","digest":"sha256:%s"}]}' \
    "$content" "$signature" > "$files/manifest"
}

# Runs the script on the served channel and holds its output and its message to the case's.
expect() {
  name="$1" output="$2" message="$3"
  status=0
  actual="$(PATH="$directory/bin:$PATH" STUB_FILES="$directory/files" BOSUN_REGISTRY_TOKEN=registry-secret \
    sh "$script" "$directory/signers" 2> "$directory/errors")" || status=$?
  if [ -n "$output" ]; then
    [ "$status" -eq 0 ] && [ "$actual" = "$output" ] && return
  elif [ "$status" -ne 0 ] && [ -z "$actual" ] && grep -Fq "$message" "$directory/errors"; then
    return
  fi
  echo "bosun-channel-test.sh: $name: status $status, output '$actual'" >&2
  cat "$directory/errors" >&2
  failures=$((failures + 1))
}

channel() {
  printf '{"schema":1,"channel":"%s","release":"%s","image":{"digest":"sha256:%s","reference":"%s"}}' "$1" "$2" "$image" "$3"
}
reference="ghcr.io/pithecene/bosun:1.2.3@sha256:$image"

serve "$(channel stable 1.2.3 "$reference")" signer bosun-channel
expect "a signed channel" "$reference" ''
printf ' ' >> "$directory/files/$content"
expect "a blob that misses its digest" '' 'misses its digest'

serve "$(channel stable 1.2.3 "$reference")" signer bosun-channel
printf '{"layers":[]}' > "$directory/files/manifest"
expect "a manifest without the layers" '' 'names no single layer'

serve "$(channel stable 1.2.3 "$reference")" stranger bosun-channel
expect "a stranger's signature" '' 'no allowed signer'
serve "$(channel stable 1.2.3 "$reference")" signer another-namespace
expect "a signature for another purpose" '' 'no allowed signer'

serve "$(channel beta 1.2.3 "$reference")" signer bosun-channel
expect "another channel" '' 'names no image'
serve "$(channel stable 1.2.3 "ghcr.io/stranger/bosun:1.2.3@sha256:$image")" signer bosun-channel
expect "another repository's image" '' 'names no image'
serve "$(channel stable 1.2.3 "ghcr.io/pithecene/bosun:1.2.3")" signer bosun-channel
expect "an image without its digest" '' 'names no image'

serve "$(channel stable '1.2.3\n' "ghcr.io/pithecene/bosun:1.2.3\\n@sha256:$image")" signer bosun-channel
expect "a release that ends in a newline" '' 'names no image'
serve "$(channel stable 1.2.3 "$reference")$(channel stable 1.2.3 "$reference")" signer bosun-channel
expect "two channels in one blob" '' 'names no image'
serve "$(channel stable 1.2.3 "$reference")" signer bosun-channel
printf '{"token":"bearer-secret\\"\\nurl = \\"x"}' > "$directory/files/token"
expect "a token that holds a setting of curl" '' 'gave no bearer token'
printf '{"token":"bearer=secret"}' > "$directory/files/token"
expect "a token with padding inside" '' 'gave no bearer token'
# The token's document holds 27 bytes, and spaces fill the rest of the response.
{ printf '{"token":"bearer-secret=="}'; printf '%1048549s' ''; } > "$directory/files/token"
expect "a response at the limit" "$reference" ''
printf ' ' >> "$directory/files/token"
expect "a response over the limit" '' 'more than 1048576 bytes'
serve "$(channel stable 1.2.3 "$reference")" signer bosun-channel
touch "$directory/files/token.fails"
expect "a failed transfer of a whole document" '' 'the transfer from'
rm "$directory/files/token.fails"

rm "$directory/files/token"
expect "a registry that refuses the token" '' 'HTTP 403'

status=0
env -u BOSUN_REGISTRY_TOKEN sh "$script" "$directory/signers" > /dev/null 2>&1 || status=$?
[ "$status" -eq 2 ] || { echo "bosun-channel-test.sh: a missing token gave status $status" >&2; failures=$((failures + 1)); }

[ "$failures" -eq 0 ] || exit 1
echo "bosun-channel-test.sh: every case holds"
