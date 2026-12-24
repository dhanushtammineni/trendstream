# December 24 dependency review

The [original 67 records](results/live-dec23/advisories.json) include duplicates. Each row represents one alias group. OSV links provide ranges and upstream references. Five unlabelled groups use the OSV CVSS v3 vectors scored separately. Package notes apply to every row beneath them. Versions are manifest pins. The local environment also contained all six versions.

## torch 2.7.1 +cpu

Direct CPU runtime in the ML image. Embeddings use safetensors. Sentiment loads a pinned binary checkpoint, so replacing cached files could expose deserialization. No PT2, scripted user code, CTC training, tensor upload or arbitrary operator selection. Release action — 2.13.0+cpu.

| Advisory | Severity | Affected function | First fixed or range boundary |
|---|---|---|---|
| [GHSA-63cw-57p8-fm3p](https://osv.dev/vulnerability/GHSA-63cw-57p8-fm3p) | HIGH | PyTorch Vulnerable to Remote Code Execution via Untrusted Checkpoint Files | 2.10.0 |
| [GHSA-887c-mr87-cxwp](https://osv.dev/vulnerability/GHSA-887c-mr87-cxwp) | MODERATE | PyTorch Improper Resource Shutdown or Release vulnerability | 2.8.0 |
| [GHSA-qfhq-4f3w-5fph](https://osv.dev/vulnerability/GHSA-qfhq-4f3w-5fph) | LOW | PyTorch is vulnerable to memory corruption through its torch.lstm_cell function | 2.10.0 |
| [GHSA-rrmf-rvhw-rf47](https://osv.dev/vulnerability/GHSA-rrmf-rvhw-rf47) | LOW | PyTorch is vulnerable to memory corruption through its torch.jit.script function | 2.13.0 |
| [GHSA-vgrw-7cvw-pwgx](https://osv.dev/vulnerability/GHSA-vgrw-7cvw-pwgx) | MODERATE | PyTorch is vulnerable to memory corruption through its unpack_sequence function | 2.9.1 |
| [PYSEC-2025-203](https://osv.dev/vulnerability/PYSEC-2025-203) | High 7.5 | LU slicing availability | 2.9.0 |
| [PYSEC-2025-204](https://osv.dev/vulnerability/PYSEC-2025-204) | High 7.5 | rot90 with randn_like | 2.9.0 |
| [PYSEC-2025-206](https://osv.dev/vulnerability/PYSEC-2025-206) | Medium 5.3 | nan_to_num integer overflow | 2.9.0 |
| [PYSEC-2026-139](https://osv.dev/vulnerability/PYSEC-2026-139) | High 7.8 | PT2 deserialization | Last affected 2.10.0 |

## sentence-transformers 5.1.2

Direct in the dashboard and semantic workers. Local loading is conditional on repository resolution or cache compromise. User text cannot choose a model path. A revision and disabled remote code alone cannot protect a writable cache. Release action — 5.6.0.

| Advisory | Severity | Affected function | First fixed or range boundary |
|---|---|---|---|
| [GHSA-jhr6-gm9c-rqjv](https://osv.dev/vulnerability/GHSA-jhr6-gm9c-rqjv) | CRITICAL | sentence-transformers local model loading bypasses trust_remote_code and executes custom Python | 5.6.0 |

## transformers 4.57.6

Direct and via sentence-transformers in ML services. Configuration loading is reachable at model startup. The two pinned encoders take text only. No Trainer, X-CLIP conversion, LightGlue, serve, custom generation or template export route. Release action — 5.25.0.

| Advisory | Severity | Affected function | First fixed or range boundary |
|---|---|---|---|
| [GHSA-29pf-2h5f-8g72](https://osv.dev/vulnerability/GHSA-29pf-2h5f-8g72) | HIGH | HuggingFace transformers vulnerable to remote code execution | 5.3.0 |
| [GHSA-69w3-r845-3855](https://osv.dev/vulnerability/GHSA-69w3-r845-3855) | MODERATE | HuggingFace Transformers allows for arbitrary code execution in the `Trainer` class | 5.0.0rc3 |
| [GHSA-fgcw-684q-jj6r](https://osv.dev/vulnerability/GHSA-fgcw-684q-jj6r) | HIGH | huggingface/transformers: Arbitrary Code Execution During Model Initialization in the LightGlue Model Loading Path | 5.5.0 |
| [GHSA-p9cj-vqc4-6qf6](https://osv.dev/vulnerability/GHSA-p9cj-vqc4-6qf6) | HIGH | Transformers: serve model-pin bypass allows arbitrary model loading and conditional code execution | 5.25.0 |
| [GHSA-x9r9-c232-4q39](https://osv.dev/vulnerability/GHSA-x9r9-c232-4q39) | HIGH | Hugging Face Transformers downloads custom generation code before trust consent | Last affected 5.8.1 |
| [GHSA-xrqw-3rrv-vx5w](https://osv.dev/vulnerability/GHSA-xrqw-3rrv-vx5w) | HIGH | Transformers save_pretrained path traversal allows arbitrary file writes through chat template names | 5.10.0 |
| [PYSEC-2025-217](https://osv.dev/vulnerability/PYSEC-2025-217) | High 7.8 | X-CLIP conversion deserialization | Last affected 5.0.0-rc0 |

## sqlparse 0.5.5

Transitive via optional dbt only. Parser and grouping are used for repository SQL. No arbitrary SQL input or PHP/Python snippet generator exposed. Malicious project edits could still stall builds. Release action — 0.6.1.

| Advisory | Severity | Affected function | First fixed or range boundary |
|---|---|---|---|
| [GHSA-3496-9g83-7v6x](https://osv.dev/vulnerability/GHSA-3496-9g83-7v6x) | MODERATE | sqlparse: Generated Python and PHP snippets allow SQL string breakout through unescaped backslashes | 0.6.0 |
| [GHSA-cfqr-cjx5-5jcm](https://osv.dev/vulnerability/GHSA-cfqr-cjx5-5jcm) | MODERATE | sqlparse: Reindentation of tuple lists causes near-cap quadratic CPU consumption | 0.6.0 |
| [GHSA-f2ff-p2ww-7p4p](https://osv.dev/vulnerability/GHSA-f2ff-p2ww-7p4p) | HIGH | sqlparse: Quadratic O(n²) DoS in group_comments | 0.6.0 |
| [GHSA-prg7-hcfm-mfcr](https://osv.dev/vulnerability/GHSA-prg7-hcfm-mfcr) | HIGH | sqlparse: Inefficient Regex Handling of Dollar-Quoted SQL Literals Leads to ReDoS (Denial of Service) | 0.6.0 |
| [GHSA-pwgv-4x5q-6m9f](https://osv.dev/vulnerability/GHSA-pwgv-4x5q-6m9f) | HIGH | sqlparse: TokenList.__init__ materializes O(subtree) value per group, causing CPU DoS before depth/token caps trigger | 0.6.0 |
| [GHSA-xmww-55xg-h3vc](https://osv.dev/vulnerability/GHSA-xmww-55xg-h3vc) | MODERATE | sqlparse: Generated PHP snippets allow code injection through unescaped `$` interpolation | 0.6.1 |

## filelock 4.2.4

Transitive via Hub and Torch in ML services. Standard cache locking can run during downloads. No direct async, strict or read/write lock API in application code. Shared writable paths and hostile local users increase race risk. Release action — 4.3.0.

| Advisory | Severity | Affected function | First fixed or range boundary |
|---|---|---|---|
| [GHSA-22wc-j8c9-7gxg](https://osv.dev/vulnerability/GHSA-22wc-j8c9-7gxg) | MODERATE | filelock: ReadWriteLock can overwrite victim-owned files through a directory swap | 4.3.0 |
| [GHSA-386w-3w6q-9c53](https://osv.dev/vulnerability/GHSA-386w-3w6q-9c53) | LOW | FileLock on Unix lets two processes hold one lock after another user removes the lock file | 4.2.12 |
| [GHSA-57mc-wxv7-332q](https://osv.dev/vulnerability/GHSA-57mc-wxv7-332q) | LOW | filelock: Read-handle oplock stalls unrelated async tasks on Windows | 4.3.0 |
| [GHSA-5qxg-3g64-7g62](https://osv.dev/vulnerability/GHSA-5qxg-3g64-7g62) | LOW | filelock: Shared-directory entries delay read-write locks beyond timeout | 4.3.0 |
| [GHSA-69rv-9gxw-r2jh](https://osv.dev/vulnerability/GHSA-69rv-9gxw-r2jh) | LOW | filelock: SoftFileLock recovery can admit two holders through a foreign-owned record | 4.3.0 |
| [GHSA-6hxh-7x44-pwfg](https://osv.dev/vulnerability/GHSA-6hxh-7x44-pwfg) | LOW | filelock: Windows read-handle oplock holds stale soft-lock recovery past timeout | 4.3.0 |
| [GHSA-6w8w-m5rc-xhvp](https://osv.dev/vulnerability/GHSA-6w8w-m5rc-xhvp) | LOW | filelock: Mixed strict and soft locks can overlap after foreign sentinel removal | 4.3.0 |
| [GHSA-7mx6-8qvh-pvc4](https://osv.dev/vulnerability/GHSA-7mx6-8qvh-pvc4) | LOW | filelock: Linux overflow UID can admit attacker-owned lock trees | 4.3.0 |
| [GHSA-8f2v-28m2-26xx](https://osv.dev/vulnerability/GHSA-8f2v-28m2-26xx) | LOW | filelock: Temporary-directory exhaustion can expose files through strict lock publication | 4.3.0 |
| [GHSA-8gxc-gmm5-cjc4](https://osv.dev/vulnerability/GHSA-8gxc-gmm5-cjc4) | LOW | filelock: Failed async release can unlock under a later holder | 4.3.0 |
| [GHSA-c7vg-7rqj-fjhq](https://osv.dev/vulnerability/GHSA-c7vg-7rqj-fjhq) | MODERATE | filelock: Untrusted lock waits can stall release of private async locks | 4.3.0 |
| [GHSA-cx2x-xp53-fq3w](https://osv.dev/vulnerability/GHSA-cx2x-xp53-fq3w) | MODERATE | filelock: Failed async lock construction disables fork resets for other locks | 4.3.0 |
| [GHSA-f37p-fqrx-f498](https://osv.dev/vulnerability/GHSA-f37p-fqrx-f498) | LOW | filelock: Read-only oplock can hold strict lock acquisition past its timeout | 4.3.0 |
| [GHSA-f65c-c2qh-wf3m](https://osv.dev/vulnerability/GHSA-f65c-c2qh-wf3m) | LOW | filelock: Planted claims delay bounded StrictSoftFileLock acquires | 4.3.0 |
| [GHSA-fff3-xpx8-wvvv](https://osv.dev/vulnerability/GHSA-fff3-xpx8-wvvv) | LOW | filelock: SoftReadWriteLock admits overlapping writers after directory inode reuse | 4.3.0 |
| [GHSA-fmp2-7mgr-gp5h](https://osv.dev/vulnerability/GHSA-fmp2-7mgr-gp5h) | MODERATE | filelock: Planted Windows path prevents private soft-lock recovery | 4.3.0 |
| [GHSA-gqj6-5294-r46r](https://osv.dev/vulnerability/GHSA-gqj6-5294-r46r) | LOW | filelock: Strict soft lock can chmod unrelated directory | 4.3.0 |
| [GHSA-gvhc-qmqx-22pq](https://osv.dev/vulnerability/GHSA-gvhc-qmqx-22pq) | LOW | filelock: SoftFileLock recovery can admit two holders through a live break name | 4.3.0 |
| [GHSA-h4mc-mqxc-5vrm](https://osv.dev/vulnerability/GHSA-h4mc-mqxc-5vrm) | LOW | filelock: Soft locks admit overlapping holders with a foreign procfs mount | 4.3.0 |
| [GHSA-hjx8-83j4-9x3q](https://osv.dev/vulnerability/GHSA-hjx8-83j4-9x3q) | LOW | filelock: ReadWriteLock can delete a private file from a leftover SQLite journal | 4.3.0 |
| [GHSA-j77v-qg7h-37qr](https://osv.dev/vulnerability/GHSA-j77v-qg7h-37qr) | LOW | filelock: SoftReadWriteLock timeout overrun on growing generation log | 4.3.0 |
| [GHSA-jcf5-mpj4-xfg8](https://osv.dev/vulnerability/GHSA-jcf5-mpj4-xfg8) | MODERATE | filelock: ReadWriteLock can remove unrelated empty directories | 4.3.0 |
| [GHSA-jcqr-c9r9-vgjh](https://osv.dev/vulnerability/GHSA-jcqr-c9r9-vgjh) | LOW | filelock: Read-only local account can stall strict lock acquisition on Windows | 4.3.0 |
| [GHSA-jw9g-h6rh-jp8v](https://osv.dev/vulnerability/GHSA-jw9g-h6rh-jp8v) | LOW | filelock: SoftReadWriteLock admits overlapping writers through a moved writable tree | 4.3.0 |
| [GHSA-q5j8-xrw5-8mhf](https://osv.dev/vulnerability/GHSA-q5j8-xrw5-8mhf) | LOW | filelock: Writable strict sentinel can admit a soft lock beside its holder | 4.3.0 |
| [GHSA-qg3h-xpfc-449f](https://osv.dev/vulnerability/GHSA-qg3h-xpfc-449f) | LOW | filelock: Crafted lock database delays free ReadWriteLock acquisition | 4.3.0 |
| [GHSA-qhq2-c99f-cqjv](https://osv.dev/vulnerability/GHSA-qhq2-c99f-cqjv) | LOW | filelock: Read-only handles can strand strict lock claims on Windows | 4.3.0 |
| [GHSA-v72p-9mx4-gh3c](https://osv.dev/vulnerability/GHSA-v72p-9mx4-gh3c) | LOW | filelock: ReadWriteLock write holds overlap on read-only SQLite header | 4.3.0 |
| [GHSA-vggp-mrgc-7g8j](https://osv.dev/vulnerability/GHSA-vggp-mrgc-7g8j) | LOW | filelock: ReadWriteLock write holds overlap after WAL header race | 4.3.0 |
| [GHSA-x3f4-g3q6-f985](https://osv.dev/vulnerability/GHSA-x3f4-g3q6-f985) | LOW | filelock: SoftReadWriteLock heartbeat overwrites victim-owned files after inode reuse | 4.3.0 |

## pillow 13.0.0

Previously transitive via sentence-transformers in ML. No ImageMath or image input in text inference. Release action — omit from clean text image.

| Advisory | Severity | Affected function | First fixed or range boundary |
|---|---|---|---|
| [GHSA-rr9w-vmjp-9cg9](https://osv.dev/vulnerability/GHSA-rr9w-vmjp-9cg9) | MODERATE | Pillow: ImageMath integer division and modulo can trigger a hardware exception | Last affected 13.0.0 |

## Release decision and residual exposure

The [GitHub advisory](https://github.com/advisories/GHSA-jhr6-gm9c-rqjv) and [5.6.0 metadata](https://pypi.org/pypi/sentence-transformers/5.6.0/json) agree on an available fix. It accepts Python >=3.10, Torch >=1.11, Hub >=0.23 and Transformers >=4.41,<6. The first staged trial on Python 3.11.9 with 5.6.0, filelock 4.3 and Torch 2.10 CPU retained the old Hub and Transformers and reproduced the baseline retrieval and sentiment scores. Additional findings required the following changes.

| Dependency | Original → release | Reason |
|---|---|---|
| sentence-transformers | 5.1.2 → 5.6.0 | First fixed local loader |
| torch | 2.7.1+cpu → 2.13.0+cpu | 2.10 still matches PT2. 2.11 and 2.12 require setuptools <82. 2.13 fixes JIT and permits existing setuptools 84.2.1. CPU wheels only |
| transformers | 4.57.6 → 5.25.0 | Highest required fix is the serve bypass |
| huggingface-hub, tokenizers | 0.36.2 → 2.4.0, 0.22.2 → 0.23.3 | [Transformers constraints](https://pypi.org/pypi/transformers/5.25.0/json). Tokenizers 0.23.1 excluded Hub 2. Hub now needs httpx2 supplied by research pins, so Docker checks after that install |
| filelock | 4.2.4 → 4.3.0 | Resolves all 30 reported lock groups |
| sqlparse | 0.5.5 → 0.6.1 | 0.6.0 leaves PHP interpolation open |
| dbt-core, dbt-semantic-interfaces | 1.9.11 → 1.11.17, 0.7.5 → 0.9.0 | 1.9 and 1.10 lines examined exclude the fix. [1.11.17](https://pypi.org/pypi/dbt-core/1.11.17/json) permits sqlparse <0.7 and needs interfaces >=0.9. Existing dbt-duckdb 1.9.6 retained |
| Pillow | 13.0.0 → omitted in docker/ml.txt | No mandatory text dependency in 5.6.0. No upstream fix specified in scan. Existing host package retained |

New ML pins are kernels 0.19.1, markdown-it-py 4.4.0, mdurl 0.1.2, pygments 2.21.1, rich 15.0.0, shellingham 1.5.4, tomlkit 0.15.3, typer 0.29.5 and setuptools 84.2.1. hf-xet 1.8.2 was already pinned in Docker and was added on Windows. LangChain 1.7.1 and LangGraph 1.3.5 stayed fixed. See [Torch metadata](https://pypi.org/pypi/torch/2.13.0/json) and [CPU index](https://download.pytorch.org/whl/cpu/torch/).

- [Discarded 2.10 candidate](results/osv-dec24.json) still matched JIT, PT2 and Pillow. [Discarded 2.11 candidate](results/osv-release.json) matched JIT plus setuptools 81.0.0 [macOS sdist exclusion bypass](https://osv.dev/vulnerability/GHSA-h35f-9h28-mq5c) (moderate, fixed 83) and [legacy Windows wheel installation](https://osv.dev/vulnerability/GHSA-xmj3-9gf7-h52w) (low, fixed 84.1). Neither packaging operation runs in deployed text inference. The candidate was rejected.
- [Final manifest](results/osv-final.json) matched 0/128 pairs. [Installed environment](results/osv-installed.json) matched 1/124, Pillow moderate only. No critical or high matches in either set. Pillow has no dependent installed distribution. Keep image processing disabled and reassess before adding vision or using ImageMath. No package removal from existing owner caches.
- Apply read-only model mounts or restrict writers to a trusted provisioning identity, verify artifact hashes before promotion, isolate lock directories and never accept user-supplied checkpoints, model paths or dbt SQL. A compromised model source, malicious wheel or future parser issue remains possible. Recheck advisories and image contents at promotion. Scans exclude OS layers, JVM, browser code, GHCR provenance and future disclosures. Old images retain old libraries.
