

import socket
import threading
import tkinter as tk
from tkinter import ttk, filedialog, scrolledtext, messagebox
import os
import math
import time

CHUNK_SIZE = 1024  
ACK_TIMEOUT = 1.0  
MAX_RETRIES = 8


def ipv6_endpoint(addr: str, port: int):
    return (addr, int(port), 0, 0)


class Sender:
    def __init__(self, gui, local_port=9001):
        self.gui = gui
        self.local_port = local_port
        self.sock = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
        self.sock.bind(('::', local_port, 0, 0))
        self.running = False

    def send_file(self, filepath, remote_addr, remote_port):
        self.running = True
        try:
            filesize = os.path.getsize(filepath)
            filename = os.path.basename(filepath)
            total_chunks = math.ceil(filesize / CHUNK_SIZE)
            meta = f"META|{filename}|{filesize}|{CHUNK_SIZE}|{total_chunks}".encode('utf-8')
            remote = ipv6_endpoint(remote_addr, remote_port)

            self.gui.log(f"Sending META to {remote_addr}:{remote_port}: {meta}")
         
            for attempt in range(MAX_RETRIES):
                self.sock.sendto(meta, remote)
                self.sock.settimeout(ACK_TIMEOUT)
                try:
                    data, addr = self.sock.recvfrom(4096)
                except socket.timeout:
                    self.gui.log(f"META timeout, retry {attempt+1}/{MAX_RETRIES}")
                    continue
                if data.startswith(b"META_ACK"):
                    self.gui.log("META acknowledged by receiver")
                    break
            else:
                self.gui.log("Failed to receive META_ACK. Aborting.")
                self.running = False
                return

            #print("teste 1")
            with open(filepath, 'rb') as f:
                seq = 0
                sent_bytes = 0
                while True:
                    chunk = f.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    header = f"CHUNK|{seq}|{len(chunk)}\n".encode('utf-8')
                    packet = header + chunk

                    for attempt in range(MAX_RETRIES):
                        self.sock.sendto(packet, remote)
                        self.gui.log(f"Sent chunk {seq} (attempt {attempt+1})")
                        self.sock.settimeout(ACK_TIMEOUT)
                        try:
                            data, addr = self.sock.recvfrom(4096)
                        except socket.timeout:
                            continue
                        if data == f"ACK|{seq}".encode('utf-8'):
                            sent_bytes += len(chunk)
                            percent = sent_bytes / filesize * 100
                            self.gui.update_progress(percent)
                            self.gui.log(f"Received ACK for {seq}")
                            break
                    else:
                        self.gui.log(f"Failed to receive ACK for chunk {seq}. Aborting.")
                        self.running = False
                        return
                    seq += 1

     
            for attempt in range(3):
                self.sock.sendto(b"FIN", remote)
            self.gui.log("File transfer complete")
            self.gui.update_progress(100)
        except Exception as e:
            self.gui.log(f"Sender error: {e}")
        finally:
            self.running = False


class Receiver:
    def __init__(self, gui, bind_port=9001, save_dir=None):
        self.gui = gui
        self.bind_port = bind_port
        self.save_dir = save_dir or os.getcwd()
        self.sock = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
        self.sock.bind(('::', bind_port, 0, 0))
        self.running = False
        self.thread = None

    def start(self):
        if self.running:
            return
        self.running = True
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()
        self.gui.log(f"Receiver listening on [::]:{self.bind_port}")

    def stop(self):
        self.running = False
        try:
            self.sock.close()
        except:
            pass

    def _loop(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(65536)
            except Exception as e:
                self.gui.log(f"Receiver socket error: {e}")
                break
            if data.startswith(b"META|"):
                try:
                    meta_parts = data.decode('utf-8').split('|')
                    _, filename, filesize_s, chunk_size_s, total_chunks_s = meta_parts
                    filesize = int(filesize_s)
                    chunk_size = int(chunk_size_s)
                    total_chunks = int(total_chunks_s)
                except Exception as e:
                    self.gui.log(f"Invalid META received: {e}")
                    continue
                sender = addr
                self.gui.log(f"Received META from {addr}: file={filename} size={filesize} chunks={total_chunks}")
           
                self.sock.sendto(b"META_ACK", addr)

               
                out_path = os.path.join(self.save_dir, f"received_{filename}")
                with open(out_path, 'wb') as out_f:
                    received_bytes = 0
                    expected_seq = 0
                    start_time = time.time()
                    while expected_seq < total_chunks:
                        try:
                            pkt, src = self.sock.recvfrom(chunk_size + 512)
                        except Exception as e:
                            self.gui.log(f"Receiver read error: {e}")
                            break
                   
                        try:
                            header, payload = pkt.split(b"\n", 1)
                            header_text = header.decode('utf-8')
                            if not header_text.startswith('CHUNK|'):
                                continue
                            _p, seq_s, len_s = header_text.split('|')
                            seq = int(seq_s)
                            plen = int(len_s)
                        except Exception as e:
                            self.gui.log(f"Malformed chunk: {e}")
                            continue

                    #Jesus maria e josé
                        if seq == expected_seq:
                            out_f.write(payload[:plen])
                            received_bytes += plen
                            expected_seq += 1
                            percent = received_bytes / filesize * 100
                            self.gui.update_progress(percent)
                            self.sock.sendto(f"ACK|{seq}".encode('utf-8'), addr)
                            self.gui.log(f"Wrote chunk {seq} ({received_bytes}/{filesize})")
                        else:
     
                            ack_seq = expected_seq - 1 if expected_seq>0 else 0
                            self.sock.sendto(f"ACK|{ack_seq}".encode('utf-8'), addr)

            
                    elapsed = time.time() - start_time
                    self.gui.log(f"Receive finished: {out_path} ({received_bytes} bytes) in {elapsed:.1f}s")
                    self.gui.update_progress(100)


class P2PGUI:
    def __init__(self, root):
        self.root = root
        root.title("P2P UDP IPv6 - File Transfer (Demo)")

        frm = ttk.Frame(root, padding=12)
        frm.grid(sticky='nsew')

        # MOdo
        ttk.Label(frm, text="Mode:").grid(column=0, row=0, sticky='w')
        self.mode = tk.StringVar(value='receiver')
        ttk.Radiobutton(frm, text='Receiver', variable=self.mode, value='receiver').grid(column=1, row=0)
        ttk.Radiobutton(frm, text='Sender', variable=self.mode, value='sender').grid(column=2, row=0)

        # Local port
        ttk.Label(frm, text="Local port:").grid(column=0, row=1, sticky='w')
        self.local_port_entry = ttk.Entry(frm)
        self.local_port_entry.insert(0, '9001')
        self.local_port_entry.grid(column=1, row=1, sticky='w')

        # Remote 
        ttk.Label(frm, text="Remote IPv6:").grid(column=0, row=2, sticky='w')
        self.remote_addr_entry = ttk.Entry(frm, width=30)
        self.remote_addr_entry.insert(0, '::1')
        self.remote_addr_entry.grid(column=1, row=2, sticky='w')
        ttk.Label(frm, text="Port:").grid(column=2, row=2, sticky='w')
        self.remote_port_entry = ttk.Entry(frm, width=8)
        self.remote_port_entry.insert(0, '9001')
        self.remote_port_entry.grid(column=3, row=2, sticky='w')

        # Escolher arquivo
        ttk.Button(frm, text="Choose file", command=self.choose_file).grid(column=0, row=3)
        self.file_label = ttk.Label(frm, text="No file selected")
        self.file_label.grid(column=1, row=3, columnspan=3, sticky='w')

        # Botões
        ttk.Button(frm, text="Start Receiver", command=self.start_receiver).grid(column=0, row=4)
        ttk.Button(frm, text="Send File", command=self.start_send).grid(column=1, row=4)

        # Barra de Progresso
        self.progress = ttk.Progressbar(frm, orient='horizontal', length=400, mode='determinate')
        self.progress.grid(column=0, row=5, columnspan=4, pady=8)

        # Log
        self.logbox = scrolledtext.ScrolledText(frm, width=80, height=12)
        self.logbox.grid(column=0, row=6, columnspan=4)

        self.sender = None
        self.receiver = None
        self.selected_file = None

    def choose_file(self):
        path = filedialog.askopenfilename(title='Select a file to send', filetypes=[('Text files','*.txt'),('All files','*.*')])
        if path:
            self.selected_file = path
            self.file_label['text'] = path
            self.log(f"Selected file: {path}")

    def log(self, txt):
        ts = time.strftime('%H:%M:%S')
        self.logbox.insert('end', f"[{ts}] {txt}\n")
        self.logbox.see('end')

    def update_progress(self, percent):
        self.progress['value'] = percent
        self.root.update_idletasks()

    def start_receiver(self):
        port = int(self.local_port_entry.get())
        if self.receiver and self.receiver.running:
            messagebox.showinfo('Receiver', 'Receiver already running')
            return
        self.receiver = Receiver(self, bind_port=port, save_dir=os.getcwd())
        self.receiver.start()

    def start_send(self):
        if self.mode.get() != 'sender':
            if messagebox.askyesno('Mode', 'You are not in Sender mode. Switch to Sender mode?'):
                self.mode.set('sender')
            else:
                return
        if not self.selected_file:
            messagebox.showwarning('File', 'Choose a file first')
            return
        remote = self.remote_addr_entry.get()
        rport = int(self.remote_port_entry.get())
        self.sender = Sender(self, local_port=int(self.local_port_entry.get()))
        t = threading.Thread(target=self.sender.send_file, args=(self.selected_file, remote, rport), daemon=True)
        t.start()

if __name__ == '__main__':
    root = tk.Tk()
    app = P2PGUI(root)
    root.mainloop()
