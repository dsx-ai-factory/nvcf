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

import json
import os
import time
import uvicorn
from pydantic import BaseModel, Field, model_validator
from fastapi import FastAPI, status
from fastapi.responses import StreamingResponse


# Upper bounds on what one request may ask for. Without them a tiny request
# body can make the server build an arbitrarily large response or stream for
# an arbitrarily long time. Raise them through the environment for load tests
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

class Echo(BaseModel):
    message: str
    delay: float = Field(0.000001, ge=0, le=MAX_DELAY_SECONDS)
    repeats: int = Field(1, ge=0, le=MAX_REPEATS)
    stream: bool = False

    @model_validator(mode="after")
    def check_limits(self):
        # Streamed or not, the response carries the message once per repeat.
        # Count it as sent: JSON-escaped, or framed as a server-sent event.
        if self.stream:
            unit = len(f"data: {self.message}\n\n".encode())
        else:
            unit = len(json.dumps(self.message, ensure_ascii=False).encode()) - 2
        if unit * self.repeats > MAX_RESPONSE_BYTES:
            raise ValueError(f"response size exceeds {MAX_RESPONSE_BYTES} bytes")
        if self.stream and self.delay * self.repeats > MAX_DURATION_SECONDS:
            raise ValueError(f"delay times repeats exceeds {MAX_DURATION_SECONDS} seconds")
        return self


@app.post("/echo")
async def echo(echo: Echo):
    if echo.stream:
        def stream_text():
            for _ in range(echo.repeats):
                time.sleep(echo.delay)
                yield f"data: {echo.message}\n\n"
        return StreamingResponse(stream_text(), media_type="text/event-stream")
    else:
        time.sleep(echo.delay)
        return echo.message*echo.repeats

@app.get("/yeet")
async def yeet():
    return "yeet"

@app.get("/query")
async def query_params(name: str = None, age: int = None, active: bool = True):
    response = {
        "message": "Query parameters received",
        "parameters": {
            "name": name,
            "age": age,
            "active": active
        }
    }
    return response


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, workers=int(os.getenv('WORKER_COUNT', 500)))
