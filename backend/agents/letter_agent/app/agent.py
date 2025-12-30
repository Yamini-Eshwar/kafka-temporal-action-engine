"""
Letter Agent using LangChain 1.2.0 for intelligent letter processing.

This agent uses LangChain's latest patterns for:
- Input validation
- Template selection
- Address verification
- Letter generation
"""

from typing import Dict, Any
from langchain_openai import ChatOpenAI
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.output_parsers import JsonOutputParser
from langchain_core.tools import tool
import httpx
import structlog

logger = structlog.get_logger()


@tool
def validate_address(address: Dict[str, str]) -> Dict[str, Any]:
    """
    Validate a mailing address using Lob API.

    Args:
        address: Address dictionary with line1, city, state, zip

    Returns:
        Validation result with deliverability status
    """
    # Mock implementation - replace with actual Lob API call
    return {
        "valid": True,
        "deliverability": "deliverable",
        "standardized_address": address
    }


@tool
def send_letter_via_lob(
    recipient: Dict[str, str],
    template_id: str,
    variables: Dict[str, Any],
    lob_api_key: str
) -> Dict[str, Any]:
    """
    Send a letter via Lob API.

    Args:
        recipient: Recipient address dictionary
        template_id: Lob template ID
        variables: Template variables
        lob_api_key: Lob API key

    Returns:
        Letter creation result with tracking info
    """
    # Mock implementation - replace with actual Lob API call
    return {
        "id": f"ltr_{recipient.get('name', 'unknown')}_123",
        "url": "https://lob.com/track/ltr_123",
        "expected_delivery_date": "2025-12-22",
        "status": "sent"
    }


class LetterAgent:
    """
    Letter sending agent using LangChain 1.2.0.

    This agent intelligently processes letter requests using:
    - GPT-4o-mini for validation and error handling
    - LangChain chains for processing pipeline
    - Lob API for actual letter sending
    """

    def __init__(self, lob_api_key: str | None = None):
        """
        Initialize Letter Agent.

        Args:
            lob_api_key: Lob API key for sending letters
        """
        self.lob_api_key = lob_api_key

        # Initialize LLM for intelligent processing
        self.llm = ChatOpenAI(
            model="gpt-4o-mini",
            temperature=0  # Deterministic for validation
        )

        # Tools available to agent
        self.tools = [validate_address, send_letter_via_lob]

        logger.info(
            "letter_agent_initialized",
            model="gpt-4o-mini",
            tools=len(self.tools)
        )

    async def execute(self, action_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute letter sending action with intelligent processing.

        Steps:
        1. Validate input data using LLM
        2. Verify address deliverability
        3. Process template variables
        4. Send letter via Lob API
        5. Return tracking information

        Args:
            action_data: Action data from workflow

        Returns:
            Execution result with letter tracking info
        """
        action_id = action_data.get("id")
        letter_data = action_data.get("action_data", {})

        logger.info(
            "executing_letter_action",
            action_id=action_id,
            recipient=letter_data.get("recipient_name")
        )

        try:
            # Step 1: Validate input data with LLM
            validation_result = await self._validate_input(letter_data)

            if not validation_result["valid"]:
                logger.error(
                    "input_validation_failed",
                    action_id=action_id,
                    errors=validation_result.get("errors")
                )
                return {
                    "status": "failed",
                    "error": f"Input validation failed: {validation_result.get('errors')}"
                }

            # Step 2: Verify address
            address = letter_data.get("recipient_address", {})
            address_validation = validate_address.invoke({"address": address})

            if not address_validation["valid"]:
                logger.error(
                    "address_validation_failed",
                    action_id=action_id,
                    address=address
                )
                return {
                    "status": "failed",
                    "error": "Address is not deliverable"
                }

            # Step 3: Send letter via Lob
            lob_result = send_letter_via_lob.invoke({
                "recipient": {
                    "name": letter_data.get("recipient_name"),
                    **address_validation["standardized_address"]
                },
                "template_id": letter_data.get("template_id"),
                "variables": letter_data.get("variables", {}),
                "lob_api_key": self.lob_api_key
            })

            logger.info(
                "letter_sent_successfully",
                action_id=action_id,
                letter_id=lob_result["id"],
                expected_delivery=lob_result.get("expected_delivery_date")
            )

            return {
                "status": "completed",
                "letter_id": lob_result["id"],
                "tracking_url": lob_result["url"],
                "expected_delivery_date": lob_result.get("expected_delivery_date")
            }

        except Exception as e:
            logger.error(
                "letter_execution_failed",
                action_id=action_id,
                error=str(e)
            )
            return {
                "status": "failed",
                "error": str(e)
            }

    async def _validate_input(self, letter_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate letter input data using LLM.

        Uses LangChain 1.2.0 chain pattern for validation.

        Args:
            letter_data: Letter data to validate

        Returns:
            Validation result with errors if invalid
        """
        # Create validation prompt
        prompt = ChatPromptTemplate.from_messages([
            ("system", """You are a letter validation expert.
            Validate the provided letter data and check for:
            1. Required fields: recipient_name, recipient_address, template_id
            2. Address has: line1, city, state, zip
            3. Variables match template requirements

            Respond with JSON:
            {{
                "valid": true/false,
                "errors": ["error1", "error2"] or []
            }}
            """),
            ("user", "Letter data: {letter_data}")
        ])

        # Create chain with JSON output parser
        chain = prompt | self.llm | JsonOutputParser()

        # Invoke chain
        result = await chain.ainvoke({"letter_data": str(letter_data)})

        return result

    async def compensate(self, letter_id: str) -> Dict[str, Any]:
        """
        Compensate (cancel) a letter.

        Note: Lob letters can only be cancelled before they're processed.
        This is a best-effort compensation.

        Args:
            letter_id: Lob letter ID to cancel

        Returns:
            Compensation result
        """
        logger.info("compensating_letter", letter_id=letter_id)

        try:
            # Attempt to cancel letter via Lob API
            # Mock implementation - replace with actual Lob API call
            if not self.lob_api_key:
                return {
                    "status": "failed",
                    "error": "No Lob API key configured"
                }

            # Actual implementation would call:
            # DELETE https://api.lob.com/v1/letters/{letter_id}

            logger.info("letter_cancelled", letter_id=letter_id)

            return {
                "status": "compensated",
                "letter_id": letter_id,
                "message": "Letter cancelled successfully"
            }

        except Exception as e:
            logger.error(
                "compensation_failed",
                letter_id=letter_id,
                error=str(e)
            )
            return {
                "status": "failed",
                "error": f"Compensation failed: {str(e)}"
            }
