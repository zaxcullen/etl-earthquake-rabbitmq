"""Entry point server Flask API + background scheduler."""
from __init__ import create_app

app = create_app()

if __name__ == '__main__':
    # Menjalankan Flask HTTP server pada port 5000 (di-expose ke host port 8090 via Docker)
    app.run(host='0.0.0.0', port=5000, use_reloader=False)
