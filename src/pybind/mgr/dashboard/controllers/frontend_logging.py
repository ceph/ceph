import logging

from . import BaseController, Endpoint, UIRouter

logger = logging.getLogger(__name__)

MAX_BODY_SIZE = 64 * 1024
MAX_URL_LENGTH = 2048
MAX_MESSAGE_LENGTH = 4096
MAX_STACK_LENGTH = 16384


def _truncate(value, limit):
    return str(value)[:limit] if value is not None else None


@UIRouter('/logging')
class FrontendLogging(BaseController):
    _cp_config = {'request.body.maxbytes': MAX_BODY_SIZE}

    @Endpoint('POST', path='js-error')
    def jsError(self, url, message, stack=None):  # noqa: N802
        logger.error('(%s): %s\n %s\n',
                     _truncate(url, MAX_URL_LENGTH),
                     _truncate(message, MAX_MESSAGE_LENGTH),
                     _truncate(stack, MAX_STACK_LENGTH))
