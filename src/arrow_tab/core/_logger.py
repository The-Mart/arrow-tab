import datetime
import json
import logging

PARAMETERS = {
    "asctime",
    "exc_info",
    "msecs",
    "exc_text",
    "created",
    "stack_info",
    "thread",
    "relativeCreated",
    "process",
    "module",
    "pathname",
    "funcName",
    "msg",
    "lineno",
    "taskName",
    "name",
    "args",
    "levelname",
    "levelno",
    "threadName",
    "filename",
    "processName",
}


class ConsoleFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        dt = datetime.datetime.fromtimestamp(record.created).astimezone()
        lvl = record.levelname
        name = record.name
        f = record.funcName
        mod = record.module
        line = record.lineno
        msg = record.getMessage()
        final_message = f"{dt} [{lvl}]|{name}| ({mod} on {f} in {line}): {msg}"
        if record.exc_info:
            exc_info = self.formatException(record.exc_info)
            final_message += f"ExcInfo: {exc_info}"
        return final_message


class JsonLinesFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        message = {
            "datetime": datetime.datetime.fromtimestamp(record.created).astimezone(),
            "level": record.levelname,
            "name": record.name,
            "module": record.module,
            "function": record.funcName,
            "line_number": record.lineno,
            "message": record.getMessage(),
        }

        for key in record.__dict__.keys():
            if key not in PARAMETERS:
                message[key] = getattr(record, key)

        if record.exc_info:
            message["exc_info"] = self.formatException(record.exc_info)
        if record.stack_info:
            message["stack_info"] = self.formatStack(record.stack_info)
        return json.dumps(obj=message)
