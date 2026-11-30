"""Demonstra clientes concorrentes, fila de espera e liberação de empréstimo."""

from __future__ import annotations

import argparse
import queue
import threading
import time
from typing import Any
from uuid import uuid4

import psycopg

from biblioteca_distribuida.client import LibraryClient
from biblioteca_distribuida.config import Settings


Result = tuple[str, str, dict[str, Any] | str]


def _available_book(database_url: str) -> tuple[str, str, str, int]:
    with psycopg.connect(database_url) as connection:
        book = connection.execute(
            """
            SELECT b.id::text, b.title, b.category, b.available_copies
            FROM books b
            WHERE b.available_copies > 0
              AND NOT EXISTS (
                  SELECT 1
                  FROM waitlist w
                  WHERE w.book_id = b.id AND w.status = 'WAITING'
              )
            ORDER BY b.available_copies DESC, b.title
            LIMIT 1
            """
        ).fetchone()

    if book is None:
        raise RuntimeError(
            "Não há livro com exemplares disponíveis e sem fila ativa. "
            "Devolva um empréstimo ou aguarde a fila atual antes de repetir."
        )

    book_id, title, category, available_copies = book
    return book_id, title, category, available_copies


def _show_stock(database_url: str, book_id: str, title: str) -> None:
    with psycopg.connect(database_url) as connection:
        book = connection.execute(
            """
            SELECT total_copies, available_copies
            FROM books
            WHERE id = %s
            """,
            (book_id,),
        ).fetchone()
        active_loans = connection.execute(
            """
            SELECT client_id
            FROM loans
            WHERE book_id = %s AND status = 'ACTIVE'
            ORDER BY borrowed_at, id
            """,
            (book_id,),
        ).fetchall()
        waiting = connection.execute(
            """
            SELECT client_id
            FROM waitlist
            WHERE book_id = %s AND status = 'WAITING'
            ORDER BY id
            """,
            (book_id,),
        ).fetchall()

    if book is None:
        raise RuntimeError(f"Livro desapareceu do catálogo: {book_id}")

    total_copies, available_copies = book
    free_copies = " ".join("[L]" for _ in range(available_copies)) or "-"
    loan_copies = " ".join(
        f"[E:{_client_label(loan[0])}]" for loan in active_loans
    ) or "-"
    if waiting:
        waitlist = " -> ".join(_client_label(waiter[0]) for waiter in waiting)
    else:
        waitlist = "-"

    rows = [
        f"LIVRES      {free_copies}",
        f"EMPRESTADOS {loan_copies}",
        f"FILA FIFO   {waitlist}",
    ]
    width = max(len(title), *(len(row) for row in rows))
    border = f"+{'-' * (width + 2)}+"
    print(f"\n{border}")
    print(f"| {title:<{width}} |")
    print(border)
    for row in rows:
        print(f"| {row:<{width}} |")
    print(border)
    if available_copies + len(active_loans) != total_copies:
        print("AVISO: estoque alterado por outro processo durante a demo.")


def _client_label(client_id: str) -> str:
    if client_id.startswith("apresentacao-"):
        suffix = client_id.rsplit("-", 1)[-1]
        if suffix.isdigit():
            return f"C{suffix}"
    return client_id[-12:]


def _client_actor(
    *,
    client_id: str,
    book_id: str,
    category: str,
    start_barrier: threading.Barrier,
    results: queue.Queue[Result],
    timeout: float,
) -> None:
    client: LibraryClient | None = None
    try:
        client = LibraryClient(client_id)
        start_barrier.wait(timeout=timeout)
        request_id = client.borrow(book_id, category)
        initial = client.wait_for(request_id, timeout=timeout)
        results.put(("initial", client_id, initial))

        if initial.get("status") == "NA_FILA":
            granted = client.wait_for(request_id, timeout=timeout)
            results.put(("grant", client_id, granted))
    except Exception as error:
        results.put(("error", client_id, str(error)))
    finally:
        if client is not None:
            client.close()


def _next_result(results: queue.Queue[Result], timeout: float) -> Result:
    try:
        return results.get(timeout=timeout)
    except queue.Empty as error:
        raise TimeoutError("O cenário excedeu o tempo limite.") from error


def _return_loan(client_id: str, loan_id: str, category: str, timeout: float) -> None:
    client = LibraryClient(client_id)
    try:
        request_id = client.return_loan(loan_id, category)
        response = client.wait_for(request_id, timeout=timeout)
        if response.get("status") != "DEVOLVIDO":
            raise RuntimeError(f"Falha ao devolver empréstimo: {response}")
    finally:
        client.close()


def _print_response(client_id: str, response: dict[str, Any]) -> None:
    status = response.get("status")
    if status == "EMPRESTIMO_LIBERADO":
        status = "LIBERADO"
    print(f"  {_client_label(client_id):<3} -> {status}")


def _pause(message: str) -> None:
    input(f"\n{message}\nPressione Enter para continuar...")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Demo concorrente para apresentação da biblioteca distribuída"
    )
    parser.add_argument(
        "--pause",
        action="store_true",
        help="pausa antes da devolução e antes da limpeza para observar o painel",
    )
    parser.add_argument("--timeout", type=float, default=60.0)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout deve ser positivo.")

    settings = Settings.from_env()
    book_id, title, category, available_copies = _available_book(
        settings.database_url
    )
    client_count = available_copies + 1
    if client_count > 10:
        raise RuntimeError(
            f"O cenário precisaria de {client_count} clientes; limite seguro: 10."
        )

    run_id = uuid4().hex[:8]
    client_ids = [
        f"apresentacao-{run_id}-{index + 1}" for index in range(client_count)
    ]
    results: queue.Queue[Result] = queue.Queue()
    start_barrier = threading.Barrier(client_count)
    initial_responses: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    print(f"\nDEMO DE CONCORRÊNCIA | {title} | {client_count} clientes")
    print("[1/4] ESTOQUE INICIAL")
    _show_stock(settings.database_url, book_id, title)
    labels = " | ".join(_client_label(client_id) for client_id in client_ids)
    print(f"\n[2/4] PEDIDOS SIMULTÂNEOS | {labels}")

    threads = [
        threading.Thread(
            target=_client_actor,
            kwargs={
                "client_id": client_id,
                "book_id": book_id,
                "category": category,
                "start_barrier": start_barrier,
                "results": results,
                "timeout": args.timeout,
            },
            name=client_id,
            daemon=True,
        )
        for client_id in client_ids
    ]
    for thread in threads:
        thread.start()

    deadline = time.monotonic() + args.timeout
    while len(initial_responses) + len(errors) < client_count:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Nem todos os clientes receberam uma resposta.")
        kind, client_id, payload = _next_result(results, remaining)
        if kind == "error":
            errors.append(f"{client_id}: {payload}")
        elif kind == "initial" and isinstance(payload, dict):
            initial_responses[client_id] = payload

    for client_id in client_ids:
        response = initial_responses.get(client_id)
        if response is not None:
            _print_response(client_id, response)
    print("\nAPÓS OS PEDIDOS")
    _show_stock(settings.database_url, book_id, title)
    if errors:
        raise RuntimeError("Erro nos clientes: " + "; ".join(errors))

    borrowers = [
        (client_id, response["data"]["loan_id"])
        for client_id, response in initial_responses.items()
        if response.get("status") == "EMPRESTADO"
    ]
    waiters = [
        client_id
        for client_id, response in initial_responses.items()
        if response.get("status") == "NA_FILA"
    ]
    if len(borrowers) != available_copies or len(waiters) != 1:
        raise RuntimeError(
            "O estado mudou durante o cenário; esperado "
            f"{available_copies} empréstimos e 1 cliente na fila."
        )

    if args.pause:
        _pause("Fila formada. Enter para devolver um exemplar.")

    borrower_id, borrowed_loan_id = borrowers[0]
    waiter_id = waiters[0]
    print(f"\n[3/4] DEVOLUÇÃO | {_client_label(borrower_id)} libera a fila")
    _return_loan(borrower_id, borrowed_loan_id, category, args.timeout)

    deadline = time.monotonic() + args.timeout
    granted_response: dict[str, Any] | None = None
    while granted_response is None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"{waiter_id} não recebeu a liberação.")
        kind, client_id, payload = _next_result(results, remaining)
        if kind == "error":
            raise RuntimeError(f"{client_id}: {payload}")
        if kind == "grant" and client_id == waiter_id and isinstance(payload, dict):
            granted_response = payload

    _print_response(waiter_id, granted_response)
    if granted_response.get("status") != "EMPRESTIMO_LIBERADO":
        raise RuntimeError(f"Liberação inesperada: {granted_response}")
    _show_stock(settings.database_url, book_id, title)

    for thread in threads:
        thread.join(timeout=args.timeout)
        if thread.is_alive():
            raise TimeoutError(f"Thread cliente não encerrou: {thread.name}")

    if args.pause:
        _pause("Empréstimo transferido. Enter para restaurar o estoque.")

    print("\n[4/4] LIMPEZA")
    for client_id, loan_id in borrowers[1:]:
        _return_loan(client_id, loan_id, category, args.timeout)
    _return_loan(
        waiter_id,
        granted_response["data"]["loan_id"],
        category,
        args.timeout,
    )
    _show_stock(settings.database_url, book_id, title)
    print("\nDEMO CONCLUÍDA")


if __name__ == "__main__":
    main()
