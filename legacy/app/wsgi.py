from flask import Flask

from .routes import register_routes


def create_app() -> Flask:
    application = Flask(__name__)
    register_routes(application)
    return application


app = create_app()
