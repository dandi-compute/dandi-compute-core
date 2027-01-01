import pathlib
import re
import shlex

import beartype
import jinja2

_CONTROL_CHARACTER_RE = re.compile(r"[\x00-\x1f\x7f]")


@beartype.beartype
def _render_submission_template(*, template_file_path: pathlib.Path, values: dict[str, str | bool]) -> str:
    """
    Render a pipeline's submission script from its template.

    The templates pass every value through the ``quote`` filter, :func:`shlex.quote`. The one exception
    is an ``#SBATCH`` line, which SLURM reads rather than the shell. A line break would end that line, so
    values with control characters are refused. A template variable without a value is an error.

    Raises
    ------
    ValueError
        If a value contains a control character, such as a line break.
    """
    for name, value in values.items():
        if _CONTROL_CHARACTER_RE.search(str(value)):
            message = f"The value of `{name}` contains a control character: {value!r}."
            raise ValueError(message)

    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    environment.filters["quote"] = shlex.quote
    template = environment.from_string(template_file_path.read_text())
    script = template.render(**values)
    return script
