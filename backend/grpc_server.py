import grpc
from concurrent import futures
import configparser
import os
import shutil
import subprocess
import ftplib
import logging
import threading
import time
import json
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import updater_pb2
import updater_pb2_grpc

import data_models

logging.basicConfig(
    level=logging.INFO
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler("grpc_server.log", encoding='utf-8'),
        logging.StreamHandler()
    ]
)

config = configparser.ConfigParser()
config.read('config.ini')

FTP_SERVER = config.get('FTP', 'server', fallback='127.0.0.1')
FTP_PORT = config.getint('FTP', 'port', fallback=21)
FTP_USER = config.get('FTP', 'user', fallback='anonymous')
FTP_PASS = config.get('FTP', 'password', fallback='')
FTP_BASE_DIR = config.get('FTP', 'base_dir', fallback='/')

LOCAL_BASE_DIR = config.get('Paths', 'local_base_dir', fallback='/host_app')
BACKUP_DIR = config.get('Paths', 'backup_dir', fallback='/backup')
UPDATE_LOG_FILE = os.path.join(LOCAL_BASE_DIR, 'current_update.log')

update_lock = threading.Lock()

current_update_thread = None

db_name = config.get('Settings', 'db_name', fallback='app.db')
base_dir = os.path.dirname(os.path.abspath(__file__))
DATABASE_URI = f"sqlite:///{os.path.join(base_dir, db_name)}"

engine = create_engine(DATABASE_URI, echo=False)
SessionLocal = sessionmaker(bind=engine)

def write_update_log(message: str, is_completed: bool = False, is_error: bool = False):
    log_entry = {
        "message": message,
        "is_completed": is_completed,
        "is_error": is_error
    }
    with open(UPDATE_LOG_FILE, 'a', encoding='utf-8') as f:
        f.write(json.dumps(log_entry) + '\n')

    if is_error:
        logging.error(message)
    else:
        logging.info(message)

class UpdaterAppServicer(updater_pb2_grpc.UpdaterAppServicer):
    def GetAvailableVersions(self, request, context):
        logging.info(f"Request received from Flask! show_all = {request.show_all}")

        with SessionLocal() as session:
            if request.show_all:
                records = session.query(data_models.VersionRecord)\
                                    .order_by(data_models.VersionRecord.git_release_datetime.desc())\
                                    .all()
            else:
                officials = session.query(data_models.VersionRecord)\
                    .filter(data_models.VersionRecord.build_tag != 'unknown')\
                    .order_by(data_models.VersionRecord.git_release_datetime.desc())\
                    .limit(3).all()
                if officials:
                    threshold_date = officials[-1].git_release_datetime
                else:
                    threshold_date = "0000-00-00 00:00:00"
                
                tests = session.query(data_models.VersionRecord)\
                    .filter(data_models.VersionRecord.build_tag == 'unknown')\
                    .filter(data_models.VersionRecord.git_release_datetime >= threshold_date)\
                    .all()
                
                records = officials + tests
                records.sort(key=lambda x: x.git_release_datetime, reverse=True)

            proto_versions = []
            for r in records:
                v = updater_pb2.VersionInfo(
                    dir_name=r.dir_name or "",
                    build_tag=r.build_tag or "",
                    build_version=r.build_version or "",
                    git_release_hash=r.git_release_hash or "",
                    git_release_tag=r.git_release_tag or "",
                    git_release_datetime=r.git_release_datetime or "",
                    git_branch=r.git_branch or "",
                    is_latest=not request.show_all
                )
                proto_versions.append(v)

            logging.info(f"Sending {len(proto_versions)} versions...")
            return updater_pb2.GetVersionsResponse(versions=proto_versions)
        
    def PerformUpdate(self, request, context):
        selected_version = request.selected_version
        logging.info(f"Starting the streaming update process to version: {selected_version}")
        
        # Backup files
        yield updater_pb2.UpdateLog(log_message="[1/5] Creating a backup of old configurations...", is_completed=False)
        try:
            os.makedirs(BACKUP_DIR, exist_ok=True)
            for filename in ['docker-compose.yml', 'update.sh']:
                src = os.path.join(LOCAL_BASE_DIR, filename)
                dst = os.path.join(BACKUP_DIR, filename)
                if os.path.exists(src):
                    shutil.copy(src, dst)
            yield updater_pb2.UpdateLog(log_message="Backup created successfully", is_completed=False)
        except Exception as e:
            yield updater_pb2.UpdateLog(log_message=f"Backup error: {e}", is_completed=True)
            return
        
        yield updater_pb2.UpdateLog(log_message=f"[2/5] Downloading files for {selected_version} from FTP...", is_completed=False)
        try:
            ftp = ftplib.FTP()

            try:
                ftp.connect(FTP_SERVER, FTP_PORT)
                ftp.login(FTP_USER, FTP_PASS)
                ftp.cwd(os.path.join(FTP_BASE_DIR, selected_version))

                for filename in ['build_info.py', 'docker-compose.yml', 'update.sh']:
                    local_filepath = os.path.join(LOCAL_BASE_DIR, filename)
                    with open(local_filepath, 'wb') as f:
                        ftp.retrbinary(f'RETR {filename}', f.write)

                yield updater_pb2.UpdateLog(log_message="✅ All files downloaded successfully.", is_completed=False)
                
            finally:
                try:
                    ftp.quit()
                except Exception:
                    ftp.close()
                
        except Exception as e:
            yield updater_pb2.UpdateLog(log_message=f"❌ FTP upload error: {e}", is_completed=True)
            return
        
        yield updater_pb2.UpdateLog(log_message="[3/5] Running docker-compose pull (downloading images)...", is_completed=False)
        try:
            pull_process = subprocess.Popen(
                ['docker-compose', 'pull'],
                cwd=LOCAL_BASE_DIR,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                universal_newlines=True,
                bufsize=1
            )

            for line in pull_process.stdout:
                clean_line = line.strip()
                if clean_line:
                    yield updater_pb2.UpdateLog(log_message=f"🐳 {clean_line}", is_completed=False)

            pull_process.wait()
            
            if pull_process.returncode != 0:
                raise Exception(f"docker-compose pull exited with code {pull_process.returncode}")
            
            yield updater_pb2.UpdateLog(log_message="✅ Docker images updated successfully.")
        except Exception as e:
            yield updater_pb2.UpdateLog(log_message=f"❌ Docker Pull Error: {e}", is_completed=True)
            return
        
        yield updater_pb2.UpdateLog(log_message="[4/5] Configuring the update.sh launch script...", is_completed=False)
        try:
            update_sh_path = os.path.join(LOCAL_BASE_DIR, 'update.sh')
            if os.path.exists(update_sh_path):
                with open(update_sh_path, 'r') as f:
                    content = f.read()
                content = content.replace('___CWD___', os.getcwd())

                with open(update_sh_path, 'w') as f:
                    f.write(content)

            yield updater_pb2.UpdateLog(log_message="✅ The update.sh script is configured.", is_completed=False)
        except Exception as e:
            yield updater_pb2.UpdateLog(log_message=f"❌ Script setup error: {e}", is_completed=True)
            return
        
        yield updater_pb2.UpdateLog(log_message="[5/5] Creating a system restart trigger...", is_completed=False)
        try:
            with open(RESTART_FLAG_FILE, 'w') as f:
                f.write('restart')

            yield updater_pb2.UpdateLog(log_message="🚀 The update was successful! The system is rebooting...", is_completed=True)
        except Exception as e:
            yield updater_pb2.UpdateLog(log_message=f"❌ Error creation trigger: {e}", is_completed=True)
            return

   
def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    updater_pb2_grpc.add_UpdaterAppServicer_to_server(UpdaterAppServicer(), server)
    server.add_insecure_port('[::]:50051')
    logging.info("gRPC Server is running on port 50051 and is ready to work!")
    server.start()
    server.wait_for_termination()

if __name__ == '__main__':
    serve()