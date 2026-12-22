from typing import Annotated

from pydantic import Field

MAX_ID = 2_147_483_647
RecordId = Annotated[int, Field(ge=0, le=MAX_ID)]
