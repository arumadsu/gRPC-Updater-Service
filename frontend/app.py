from flask import Flask, render_template, request, Response
import grpc
import os
import json
from dotenv import load_dotenv

load_dotenv()

import updater_pb2
import updater_pb2_grpc

app = Flask(__name__)

GRPC_HOST = os.environ.get('GRPC_HOST', 'localhost:50051')
LOCAL_BASE_DIR = os.environ.get('LOCAL_BASE_DIR', '/host_app')

channel = grpc.insecure_channel(GRPC_HOST)
stub = updater_pb2_grpc.UpdaterAppStub(channel)

current_updating_version = None

def get_installed_build_tag():
    build_info_path = os.path.join(LOCAL_BASE_DIR, 'build_info.py')
    if not os.path.exists(build_info_path):
        return None
    
    try:
        with open(build_info_path, 'r') as f:
            for line in f:
                if 'BUILD_TAG' in line:
                    return line.split('=') [1].strip().strip("'").strip('"')
    except Exception as e:
        print(f"Error reading local version: {e}")
    return None

@app.route('/')
def index():
    show_all_flag = request.args.get('show_all') == 'true'

    installed_tag = get_installed_build_tag()

    try:
        grpc_request = updater_pb2.GetVersionsRequest(show_all=show_all_flag)
        response = stub.GetAvailableVersions(grpc_request)
        versions = response.versions
    except grpc.RpcError as e:
        print(f"gRPC communication error: {e}")
        versions = []

    return render_template('index.html', versions=versions, showing_all=show_all_flag, installed_tag=installed_tag)

@app.route('/update', methods=['POST'])
def update():
    global current_updating_version
    selected_version = request.form.get('selected_version')

    if not selected_version:
        return "No version selected", 400
    
    current_updating_version = selected_version

    return '', 204

@app.route('/stream')
def stream():
    def generate():
        global current_updating_version

        if not current_updating_version:
            payload = {"message": "Waiting for command...", "is_completed": False}
            yield f"data: {json.dumps(payload)}\n\n"
            return
        
        try:
            update_request = updater_pb2.UpdateRequest(selected_version=current_updating_version)

            log_stream = stub.PerformUpdate(update_request)

            for log in log_stream:
                # yield f"data: {log.log_message}\n\n"
                payload = {
                    "message": log.log_message,
                    "is_completed": log.is_completed
                }
                yield f"data: {json.dumps(payload)}\n\n"

                if log.is_completed:
                    break

        except grpc.RpcError as e:
            payload = {"message": f"❌ gRPC stream error: {e.details()}", "is_completed": True}
            yield f"data: {json.dumps(payload)}\n\n"
        finally:
            current_updating_version = None

    return Response(generate(), mimetype='text/event-stream')

if __name__ == '__main__':
    FLASK_PORT = int(os.environ.get('FLASK_PORT', 8888))
    app.run(host='0.0.0.0', port=FLASK_PORT, debug=True)