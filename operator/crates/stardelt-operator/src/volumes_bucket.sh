set -e
# Creates the bucket of the volumes gateway (#92): the files of every Volume live there
# (`volumes/<catalog>/<name>/`). Plain and unversioned — a volume's files are plain objects,
# and a version history would be a second copy of every upload. Safe to run again: an
# existing bucket is kept as it is.
s3() { aws --endpoint-url "$AWS_ENDPOINT_URL" "$@"; }
# The gateway can still be starting right after an install: wait before deciding the bucket is absent.
n=0
until s3 s3api list-buckets >/dev/null 2>&1; do
  n=$((n + 1))
  if [ "$n" -ge 30 ]; then
    echo "object store at $AWS_ENDPOINT_URL is not reachable" >&2
    exit 1
  fi
  sleep 2
done
if ! s3 s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1; then
  s3 s3api create-bucket --bucket "$BUCKET" >/dev/null
fi
s3 s3api head-bucket --bucket "$BUCKET"
echo "bucket $BUCKET: present (no versioning: volume files are plain objects)"
