import socket

import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from network.protocolo import *

PORTA = 9999
SERVIDOR_IP = "172.26.119.183"


class Cliente:
    def __init__(self, host=SERVIDOR_IP, porta=PORTA):
        self.host = host
        self.porta = porta

    def pedir_livro(self, titulo):
        self.conectar()
        enviar_mensagem(
            self.socket,
            PEDIR,
            titulo
        )

        operacao, resposta = receber_mensagem(self.socket)

        if operacao == ERRO:
            raise RuntimeError(resposta)

        self.desconectar()
        return resposta

    def devolver_livro(self, titulo):
        self.conectar()
        enviar_mensagem(
            self.socket,
            DEVOLVER,
            titulo
        )

        operacao, resposta = receber_mensagem(self.socket)

        if operacao == ERRO:
            raise RuntimeError(resposta)

        self.desconectar()
        return resposta

    def conectar(self):
        self.socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )
        self.socket.connect((self.host, self.porta))

    def desconectar(self):
        self.socket.close()


if __name__ == "__main__":
    cliente = Cliente()

    try:
        livro = cliente.pedir_livro("Duna")

        print("Livro recebido:", livro)

        input("Devolver livro")

        cliente.devolver_livro("Duna")

        print("Livro devolvido.")

    finally:
        cliente.desconectar()