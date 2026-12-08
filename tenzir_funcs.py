"""مولّد تلقائياً — مكتبة tenzir لـ APL.

مكتبة tenzir للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية tenzir، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

TENZIR_FUNCS = {
    "تينزير_تينزير_تينزير_اسينك_ريكورد_باتش_تدفق_ريدير": "tenzir.tenzir.tenzir.AsyncRecordBatchStreamReader",
    "تينزير_تينزير_تينزير_بي_ارو_تابل_شريحة": "tenzir.tenzir.tenzir.PyArrowTableSlice",
    "تينزير_تينزير_تينزير_بيبيلين_IO": "tenzir.tenzir.tenzir.PipelineIO",
    "تينزير_تينزير_تينزير_بيبيلين_IO_ارو": "tenzir.tenzir.tenzir.PipelineIO.arrow",
    "تينزير_تينزير_تينزير_بيبيلين_IO_ارو_اوتبوت": "tenzir.tenzir.tenzir.PipelineIO.arrow_output",
    "تينزير_تينزير_تينزير_بيبيلين_IO_ارو_ينبوت": "tenzir.tenzir.tenzir.PipelineIO.arrow_input",
    "تينزير_تينزير_تينزير_بيبيلين_IO_بايتات_اوتبوت": "tenzir.tenzir.tenzir.PipelineIO.bytes_output",
    "تينزير_تينزير_تينزير_بيبيلين_IO_بايتات_ينبوت": "tenzir.tenzir.tenzir.PipelineIO.bytes_input",
    "تينزير_تينزير_تينزير_بيبيلين_IO_جسون_اوتبوت": "tenzir.tenzir.tenzir.PipelineIO.json_output",
    "تينزير_تينزير_تينزير_بيبيلين_IO_كابتور_ستدير": "tenzir.tenzir.tenzir.PipelineIO.capture_stderr",
    "تينزير_تينزير_تينزير_بيبيلين_خطأ": "tenzir.tenzir.tenzir.PipelineError",
    "تينزير_تينزير_تينزير_بيبيلين_خيارات": "tenzir.tenzir.tenzir.PipelineOptions",
    "تينزير_تينزير_تينزير_بيبيلين_سبيك": "tenzir.tenzir.tenzir.PipelineSpec",
    "تينزير_تينزير_تينزير_بيبيلين_سبيك_فروم_ستاجيس": "tenzir.tenzir.tenzir.PipelineSpec.from_stages",
    "تينزير_تينزير_تينزير_بيبيلين_سبيك_فروم_ملف": "tenzir.tenzir.tenzir.PipelineSpec.from_file",
    "تينزير_تينزير_تينزير_بيبيلين_شغّل": "tenzir.tenzir.tenzir.PipelineRun",
    "تينزير_تينزير_تينزير_بيبيلين_شغّل_انتظار": "tenzir.tenzir.tenzir.PipelineRun.wait",
    "تينزير_تينزير_تينزير_بيبيلين_شغّل_تيرمينات": "tenzir.tenzir.tenzir.PipelineRun.terminate",
    "تينزير_تينزير_تينزير_بيبيلين_شغّل_كوليكت_اوتبوت": "tenzir.tenzir.tenzir.PipelineRun.collect_output",
    "تينزير_تينزير_تينزير_بيبيلين_شغّل_كوليكت_ستدير": "tenzir.tenzir.tenzir.PipelineRun.collect_stderr",
    "تينزير_تينزير_تينزير_بيبيلين_شغّل_كيل": "tenzir.tenzir.tenzir.PipelineRun.kill",
    "تينزير_تينزير_تينزير_تابل_شريحة": "tenzir.tenzir.tenzir.TableSlice",
    "تينزير_تينزير_تينزير_تدفق_بيبيلين": "tenzir.tenzir.tenzir.stream_pipeline",
    "تينزير_تينزير_تينزير_شغّل_بيبيلين": "tenzir.tenzir.tenzir.run_pipeline",
    "تينزير_تينزير_تينزير_شغّل_بيبيلين_تزامن": "tenzir.tenzir.tenzir.run_pipeline_sync",
    "تينزير_تينزير_تينزير_كومبليتيد_بيبيلين": "tenzir.tenzir.tenzir.CompletedPipeline",
    "تينزير_تينزير_كلي_CLI": "tenzir.tenzir.cli.CLI",
    "تينزير_تينزير_كلي_CLI_ارجومينتس": "tenzir.tenzir.cli.CLI.arguments",
    "تينزير_تينزير_كلي_CLI_تزامن_يكسيك": "tenzir.tenzir.cli.CLI.sync_exec",
    "تينزير_تينزير_كلي_CLI_يكسيك": "tenzir.tenzir.cli.CLI.exec",
    "تينزير_تينزير_كونفيرت_إلى_بيارو": "tenzir.tenzir.convert.to_pyarrow",
    "تينزير_تينزير_كونفيرت_إلى_جسون_روس": "tenzir.tenzir.convert.to_json_rows",
    "تينزير_تينزير_كونفيرت_ارو_قاموس_إلى_جسون_قاموس": "tenzir.tenzir.convert.arrow_dict_to_json_dict",
    "تينزير_تينزير_كونفيرت_تينزير_رو": "tenzir.tenzir.convert.TenzirRow",
    "تينزير_تينزير_كونفيرت_كوليكت_بيارو": "tenzir.tenzir.convert.collect_pyarrow",
    "تينزير_وتيلس_اسينسيو_شغّل_فوريفير": "tenzir.utils.asyncio.run_forever",
    "تينزير_وتيلس_اسينسيو_شوتدون": "tenzir.utils.asyncio.shutdown",
    "تينزير_وتيلس_اسينسيو_كونفيجور": "tenzir.utils.asyncio.configure",
    "تينزير_وتيلس_اسينسيو_هاندل_استثناء": "tenzir.utils.asyncio.handle_exception",
}

TENZIR_CONSTS = {
    "تينزير_وتيلس_اسينسيو_سيجتيرم": "tenzir.utils.asyncio.SIGTERM",
    "تينزير_وتيلس_اسينسيو_سيجينت": "tenzir.utils.asyncio.SIGINT",
    "تينزير_وتيلس_اسينسيو_سيغوب": "tenzir.utils.asyncio.SIGHUP",
}

IMPORT_MODULES = ['tenzir', 'tenzir.tenzir.cli', 'tenzir.tenzir.convert', 'tenzir.tenzir.tenzir', 'tenzir.utils.asyncio']
IMPORT_CHECK = r"(?<![\w.])(?:tenzir)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

TENZIR_HELP = [
    "# tenzir - مكتبة tenzir للغة APL",
]

_TENZIR_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _tenzir_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in TENZIR_CONSTS:
        return TENZIR_CONSTS[word]
    if word in TENZIR_FUNCS:
        return TENZIR_FUNCS[word] + (open_paren or "")
    return match.group(0)


def TENZIR_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _TENZIR_TOKEN.sub(_tenzir_replace, text)
