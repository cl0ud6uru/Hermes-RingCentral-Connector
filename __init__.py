"""RingCentral platform entry point for the Hermes gateway."""


def register(ctx):
    from .ringcentral_connector.adapter import register as register_platform
    register_platform(ctx)
