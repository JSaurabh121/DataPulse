
from ai_assistant.agent import ask_datapulse


def main():
    print("\n" + "=" * 60)
    print("             DATAPULSE AI ASSISTANT")
    print("=" * 60)

    print("Ask questions about your Olist analytics warehouse.")
    print("Type 'exit' to close the assistant.")

    while True:
        try:
            question = input("\nYou: ").strip()

            if question.lower() in {"exit", "quit"}:
                print("\nDataPulse AI: Goodbye!")
                break

            if not question:
                continue

            print("\nDataPulse AI is analyzing your data...\n")

            answer = ask_datapulse(question)

            print("DataPulse AI:")
            print(answer)

        except KeyboardInterrupt:
            print("\n\nDataPulse AI: Session ended.")
            break

        except Exception as exc:
            print(
                f"\nAssistant error: "
                f"{type(exc).__name__}: {exc}"
            )


if __name__ == "__main__":
    main()
