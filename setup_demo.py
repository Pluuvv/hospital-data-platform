import os, time, subprocess, base64
from pathlib import Path
from prefect import flow, task, get_run_logger
from prefect.artifacts import create_markdown_artifact
from prefect.client.orchestration import get_client

# ==========================================
# 1. SETUP DIREKTORI & FILE DUMMY
# ==========================================
BASE = Path('demo_outputs')
FRAMES = BASE / 'frames' / 'run_001'
VIDEO_OUT = BASE / 'videos'
FRAMES.mkdir(parents=True, exist_ok=True)
VIDEO_OUT.mkdir(parents=True, exist_ok=True)

# Bikin 5 frame dummy (1x1 px png) biar ffmpeg gak error
png_1x1 = base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==')
for i in range(1, 6):
    (FRAMES / f'frame_{i:04d}.png').write_bytes(png_1x1)
print(f"[OK] Frames created at {FRAMES}")

# ==========================================
# 2. DEFINISI TASK & FLOW
# ==========================================
@task(retries=2, retry_delay_seconds=1, description='Ambil data pasien dari SIMRS')
def extract_pasien():
    log = get_run_logger()
    log.info('Connecting to SIMRS PostgreSQL...')
    time.sleep(1)
    return [{'id': 1, 'nama': 'Budi', 'ruang': 'ICU'}, {'id': 2, 'nama': 'Ani', 'ruang': 'VIP'}]

@task(description='Validasi & Anonimisasi Data')
def transform_pasien(raw):
    log = get_run_logger()
    log.info(f'Processing {len(raw)} records...')
    time.sleep(1)
    return [{'patient_hash': hash(str(r['id'])), 'ward': r['ruang'], 'los': 5} for r in raw]

@task(description='Load ke Data Warehouse (Postgres)')
def load_dwh(clean):
    log = get_run_logger()
    log.info(f'Inserting {len(clean)} rows into dw.fact_patient...')
    time.sleep(1)
    return 'SUCCESS: 2 rows upserted'

@task(description='Generate Video Rekap Harian via FFmpeg (fallback dummy)')
def render_video(frames_dir, out_path):
    log = get_run_logger()
    log.info(f'Rendering video from {frames_dir}...')
    out_path = Path(out_path)  # Ensure Path object
    cmd = ['ffmpeg', '-y', '-framerate', '1', '-i', str(Path(frames_dir) / 'frame_%04d.png'), '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-vf', 'scale=640:480', str(out_path)]
    try:
        subprocess.run(cmd, check=True, capture_output=True)
        log.info(f'Video saved via ffmpeg: {out_path}')
    except FileNotFoundError:
        log.warning('ffmpeg not found, creating dummy MP4 file for demo...')
        # Buat file MP4 kosong/minimal (header only) biar artifact bisa diklik
        # Ini hanya placeholder, bukan video asli
        dummy_mp4 = b'\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom\x00\x00\x00\x08free'
        out_path.write_bytes(dummy_mp4)
        log.info(f'Dummy video created: {out_path}')
    return str(out_path)

@flow(name='ETL_RSUD_Harian', description='Pipeline ETL Data Pasien Harian RSUD')
def etl_rsud_flow(batch_date: str = '2026-12-06'):
    raw = extract_pasien()
    clean = transform_pasien(raw)
    result = load_dwh(clean)
    return result

@flow(name='Render_Video_Rekap', description='Generate Video Rekapitulasi Harian')
def video_flow(frames_dir: str = str(FRAMES), video_name: str = 'rekap_harian.mp4'):
    out_path = VIDEO_OUT / video_name
    vid_path = render_video(frames_dir, str(out_path))
    create_markdown_artifact(
        key='video-rekap-harian',
        markdown=f'''
# Video Rekap Harian RSUD
**Tanggal:** 2026-12-06 | **Status:** Rendered

<video width="640" controls>
  <source src="file://{vid_path}" type="video/mp4">
</video>

[Download MP4](file://{vid_path})
''',
        description='Video rekapitulasi harian otomatis'
    )
    return vid_path

# ==========================================
# 3. JALANKAN AD-HOC RUNS
# ==========================================
print('🚀 [1/4] Running ETL_RSUD_Harian (Success) x2...')
etl_rsud_flow(batch_date='2026-12-04')
time.sleep(1)
etl_rsud_flow(batch_date='2026-12-05')
time.sleep(1)

print('🚀 [2/4] Running Render_Video_Rekap (Success + Artifact)...')
video_flow(video_name='rekap_20261205.mp4')
time.sleep(1)

print('🚀 [3/4] Running ETL_RSUD_Harian (Failed - Simulasi Error)...')
@flow(name='ETL_RSUD_Harian_Gagal')
def etl_fail():
    @task
    def err(): raise ValueError('Koneksi DB Timeout: SIMRS Down')
    err()
try:
    etl_fail()
except Exception:
    print('✅ Expected failure captured.')
time.sleep(1)

# ==========================================
# 4. BUAT DEPLOYMENT via CLI (Prefect 3 local style)
# ==========================================
print('🚀 [4/4] Creating Deployment "etl-daily-02:00" via CLI...')
# Ensure work pool exists via CLI (ignore error if exists)
import subprocess
try:
    subprocess.run(['prefect', 'work-pool', 'create', 'default-agent', '-t', 'process'], check=True, capture_output=True)
    print('✅ Work pool "default-agent" created.')
except subprocess.CalledProcessError:
    print('✅ Work pool "default-agent" already exists.')

# Deploy via CLI (handles local storage automatically)
deploy_cmd = [
    'prefect', 'deploy', 'setup_demo.py:etl_rsud_flow',
    '-n', 'etl-daily-02:00',
    '-p', 'batch_date=2026-12-06',
    '-t', 'production', '-t', 'etl', '-t', 'rsud',
    '-q', 'default-agent'
]
print(f'Running: {" ".join(deploy_cmd)}')
try:
    subprocess.run(deploy_cmd, check=True)
    print('✅ Deployment registered via CLI.')
except subprocess.CalledProcessError as e:
    print(f'⚠️ Deploy failed (maybe already exists): {e}')

# Trigger run via API biar worker T2 yang ambil
with get_client() as client:
    deployment = client.read_deployment_by_name('ETL_RSUD_Harian/etl-daily-02:00')
    flow_run = client.create_flow_run_from_deployment(deployment.id)
    print(f'🚀 Triggered Flow Run ID: {flow_run.id} (Cek Worker T2 & UI)')

print('\n🎉 SELESAI! UI SIAP REKAM.')
print('👉 Buka http://127.0.0.1:4200 -> Flow Runs')
print('   Akan ada 5 runs: 2 Success ETL, 1 Video (Artifact), 1 Failed, 1 Deployment Run (Running/Success di Worker T2).')