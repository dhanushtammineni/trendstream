param([ValidatePattern('^[a-zA-Z0-9]+$')][string]$Run)
$base = (Resolve-Path "data/m14/$Run").Path
$folder = New-Item -ItemType Directory -Path "$base/inference" -ErrorAction Stop
if ((Get-PSDrive C).Free -lt 6500000000 -or (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory -lt 2600000) { throw "Headroom" }
docker run --rm --pull never --network none --read-only --cap-drop ALL --security-opt no-new-privileges --memory 2g --cpus 2 --tmpfs /tmp:rw,nosuid,nodev,size=128m -v "${PWD}/data/ml-cache/hub:/app/model-cache/hub:ro" -v "${PWD}/intelligence:/app/intelligence:ro" -v "${PWD}/m14/real_sentiment.py:/app/evaluate.py:ro" -v "$base/review.json:/review.json:ro" -v "$folder`:/results" -e HF_HUB_OFFLINE=1 -e EMBEDDING_CACHE_PATH=/app/model-cache/hub trendstream-ml:local python -B /app/evaluate.py
if ($LASTEXITCODE -eq 0) { Copy-Item "$folder/sentiment.json" "m14/results/$Run/" }
