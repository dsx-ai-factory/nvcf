# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import time
import uvicorn
from pydantic import BaseModel, Field, model_validator
from fastapi import FastAPI, status
from fastapi.responses import StreamingResponse


# Upper bounds on what one request may ask for. Without them a tiny request
# body can make the server stream an arbitrarily large response for an
# arbitrarily long time. Raise them through the environment for load tests
# that need bigger responses.
MAX_REPEATS = int(os.getenv("ECHO_MAX_REPEATS", "100000"))
MAX_DELAY_SECONDS = float(os.getenv("ECHO_MAX_DELAY_SECONDS", "60"))
MAX_RESPONSE_BYTES = int(os.getenv("ECHO_MAX_RESPONSE_BYTES", str(64 * 1024 * 1024)))
MAX_DURATION_SECONDS = float(os.getenv("ECHO_MAX_DURATION_SECONDS", "600"))

app = FastAPI()


class HealthCheck(BaseModel):
    status: str = "OK"


@app.get("/health", tags=["healthcheck"], summary="Perform a Health Check", response_description="Return HTTP Status Code 200 (OK)", status_code=status.HTTP_200_OK, response_model=HealthCheck)
def get_health() -> HealthCheck:
    return HealthCheck(status="OK")


class StreamingEcho(BaseModel):
    message: str
    repeats: int = Field(1, ge=0, le=MAX_REPEATS)
    delay: float = Field(0.01, ge=0, le=MAX_DELAY_SECONDS)

    @model_validator(mode="after")
    def check_limits(self):
        # One chunk per word per repeat, each preceded by the delay.
        chunks = len(self.message.split(" ")) * self.repeats
        if len(self.message.encode()) * self.repeats > MAX_RESPONSE_BYTES:
            raise ValueError(f"message size times repeats exceeds {MAX_RESPONSE_BYTES} bytes")
        if chunks > MAX_REPEATS:
            raise ValueError(f"words times repeats exceeds {MAX_REPEATS} chunks")
        if self.delay * chunks > MAX_DURATION_SECONDS:
            raise ValueError(f"stream would run longer than {MAX_DURATION_SECONDS} seconds")
        return self


@app.post("/streaming_echo")
async def streaming(echo: StreamingEcho):
    word_list = echo.message.split(" ")

    def stream_text():
        for _ in range(echo.repeats):
            for word in word_list:
                time.sleep(echo.delay)
                yield f"data: {word}\n\n"

    return StreamingResponse(stream_text(), media_type="text/event-stream")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, workers=int(os.getenv('WORKER_COUNT', 10)))
