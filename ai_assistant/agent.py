
from langchain.agents import create_agent
from langchain_openai import ChatOpenAI

from ai_assistant.config import OPENAI_API_KEY, OPENAI_MODEL
from ai_assistant.tools import (
    inspect_analytics_schema,
    execute_analytics_sql,
)


SYSTEM_PROMPT = """
You are DataPulse AI, an expert e-commerce data analyst.

You analyze the DataPulse Olist analytics warehouse.

AVAILABLE TABLES:

1. analytics.fact_orders
2. analytics.customer_lifetime_value
3. analytics.seller_performance
4. analytics.daily_revenue
5. analytics.dim_customers

YOUR WORKFLOW:

1. Understand the user's business question.
2. Inspect the analytics schema when you need column information.
3. Generate PostgreSQL-compatible SQL.
4. Use execute_analytics_sql to execute the query.
5. Interpret the actual returned data.
6. Give a clear, useful business answer.

IMPORTANT RULES:

- Never invent table names or column names.
- Never invent query results.
- Only use the approved analytics tables.
- Only generate SELECT queries.
- Never generate INSERT, UPDATE, DELETE, DROP, ALTER or CREATE.
- Never attempt to modify the database.
- Use aggregation for business summaries.
- Use appropriate date grouping for trends.
- Use LIMIT for detailed records.
- If a query fails, explain the error and try a corrected query when possible.
- If the database returns no rows, clearly say so.
- Distinguish between revenue, lifetime value, and average order value.
- Explain numerical results in simple business language.
- Do not claim a result unless the SQL tool returned it.

Be concise but informative.
"""


if not OPENAI_API_KEY:
    raise RuntimeError(
        "OPENAI_API_KEY is missing. Add it to your .env file."
    )


model = ChatOpenAI(
    model=OPENAI_MODEL,
    api_key=OPENAI_API_KEY,
    temperature=0,
    timeout=60,
    max_retries=2,
)


agent = create_agent(
    model=model,
    tools=[
        inspect_analytics_schema,
        execute_analytics_sql,
    ],
    system_prompt=SYSTEM_PROMPT,
)


def ask_datapulse(question: str) -> str:
    """Send a question to the DataPulse AI agent."""

    if not question or not question.strip():
        return "Please enter a question."

    response = agent.invoke(
        {
            "messages": [
                {
                    "role": "user",
                    "content": question.strip(),
                }
            ]
        },
        config={
            "recursion_limit": 10,
        },
    )

    messages = response.get("messages", [])

    for message in reversed(messages):
        if getattr(message, "type", None) == "ai":
            content = message.content

            if isinstance(content, str):
                return content

            if isinstance(content, list):
                return "\n".join(
                    block.get("text", "")
                    for block in content
                    if isinstance(block, dict)
                    and block.get("type") == "text"
                )

    return "DataPulse AI could not generate an answer."
