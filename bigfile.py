import requests
import uuid
import math
import re
import os
import sys
from urllib.parse import quote
from queue import Queue
import concurrent.futures
import psutil

class bigfile:

    def __init__(self,host,user_name,password,file,path,concurrent_transfers,chunk_size):
#       Collect the input and perform an input check

        self.host=host
        self.user_name=user_name
        self.password=password
        self.file=file
        self.path=path.strip('/')

        try:
            self.concurrent_transfers=int(concurrent_transfers)
        except ValueError:
            print("The value you have entered is not a valid number", file=sys.stderr)
            sys.exit(1)

        if self.concurrent_transfers<=0:
            print(f"{self.concurrent_transfers} is not a valid number", file=sys.stderr)
            sys.exit(1)

        try:
            self.chunk_size=int(chunk_size)
        except ValueError:
            print("The value you have entered is not a valid number", file=sys.stderr)
            sys.exit(1)

        if self.chunk_size<=0:
            print(f"{self.chunk_size} is not a valid number", file=sys.stderr)
            sys.exit(1)

        self.url='https://'+self.host+'/remote.php/dav'


    def upload_file(self):

        if os.path.exists(self.file) == False:
            print(f"{file} does not exist", file=sys.stderr)
            sys.exit(1)

        uploads=self.url+'/uploads/'+self.user_name
        path_url=self.url+'/files/'+self.user_name

# This is the maximum defined by Nextcloud
# Do not change!!!
        max_chunks=10000

        tmpdir='bigfileupload-'+self.user_name+'-'+str(uuid.uuid4())

        self._mkdir(path_url,self.path)
        self._mkdir(uploads,tmpdir)

        file_size=os.path.getsize(self.file)
        if math.ceil(file_size/self.chunk_size)>max_chunks:
            print("Maximum number of chunks is exceeded.", file=sys.stderr)
            print("Choose a chunk size of at least "+str(math.ceil(file_size/max_chunks)), file=sys.stderr)
            sys.exit(3)

        part_list=self._splitfile(file_size)
        number_of_chunks=len(part_list)

        concurrent_uploads=min(self.concurrent_transfers,number_of_chunks)

# The chunks are read in parallel and stored in memory. Therefore there needs to
# be enough memory in the system. We don't want this programme to use more than
# half of the available RAM. If the block size X the number of
# concurrent transfers exceeds half the available RAM, then the number of transfers is
# reduced.
        available_memory=psutil.virtual_memory().available
        concurrent_uploads=min(math.floor(0.5*available_memory/self.chunk_size),concurrent_uploads)
        if concurrent_uploads==0:
            print("Choose a chunk size smaller than: "+str(math.floor(0.5*available_memory))+" bytes", file=sys.stderr)
            sys.exit(2)

        destination_url=path_url+'/'+quote(self.path+'/'+os.path.basename(self.file))
        upload_url=uploads+'/'+tmpdir

        q = Queue(maxsize = number_of_chunks)
        for p in part_list:
            q.put(p)

        f=open(self.file,'rb')
        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrent_uploads) as executor:
            for i in range(concurrent_uploads):
                executor.submit(self._upload,q,file_size,upload_url,destination_url,f)

        q.join()
        f.close()

        print("Assembling the chunks and copy the data to: "+destination_url)
        self._move_to_destination(file_size,upload_url,destination_url)

    def download_file(self):


        auth=(self.user_name,self.password)
        download_url=self.url+'/files/'+self.user_name+'/'+self.path+'/'+self.file
        head_response = requests.head(download_url,auth=auth)
        file_size = int(head_response.headers.get('Content-Length', 0))

        if file_size == 0:
            print("Could not determine file size", file=sys.stderr)
            sys.exit(2)
    
        print(f"File size: {file_size} bytes")
        print(f"Downloading in {self.chunk_size} byte chunks...\n")

        part_list=self._splitfile(file_size)
        number_of_chunks=len(part_list)

        concurrent_downloads=min(self.concurrent_transfers,number_of_chunks)

# The chunks are downloaded in parallel and stored in memory. Therefore there needs to
# be enough memory in the system. We don't want this programme to use more than
# half of the available RAM. If the block size X the number of
# concurrent transfers exceeds half the available RAM, then the number of transfers is
# reduced.
        available_memory=psutil.virtual_memory().available
        concurrent_downloads=min(math.floor(0.5*available_memory/self.chunk_size),concurrent_downloads)
        if concurrent_downloads==0:
            print("Choose a chunk size smaller than: "+str(math.floor(0.5*available_memory))+" bytes", file=sys.stderr)
            sys.exit(2)

        q = Queue(maxsize = number_of_chunks)
        for p in part_list:
            q.put(p)

        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrent_downloads) as executor:
            for i in range(concurrent_downloads):
                executor.submit(self._download,q,file_size,download_url,self.file)

        q.join()

        print("Assembling the chunks and copy the data to: "+self.file)
        self._assemble_file()

    def _create_dir(self,url,dirlist):

        if len(dirlist)==0: return

        d=dirlist.pop()
        tmpurl=url+'/'+d
        auth=(self.user_name,self.password)

        r=requests.request('PROPFIND',tmpurl,auth=auth)
        if r.status_code==404:
            r=requests.request('MKCOL',tmpurl,auth=auth)
            if not ( r.status_code>=200 and r.status_code<300 ):
                print("Unable to create "+tmpurl,file=sys.stderr)
                print("Error code: "+str(r.status_code),file=sys.stderr)
                sys.exit(2)
  
        self._create_dir(tmpurl,dirlist)
    
    def _mkdir(self,url,dir):

        dirlist=dir.split('/')
        dirlist.reverse()

        self._create_dir(url,dirlist)

    def _splitfile(self,size):
        list=[]
        offset=0
        cnt=1
        while size>0:
            chunk=min(self.chunk_size,size)
            counter="{:05d}".format(cnt)
            list.append([counter,offset,chunk])
            offset+=chunk
            size-=chunk
            cnt+=1
        return list

    def _read_in_chunk(self,f,offset,chunk):
        f.seek(offset,0)
        data=f.read(chunk)
        yield data

    def _upload(self,q,sz,upl,dst,f):
        headers={'OC-Total-Length':str(sz),'Destination':dst}
        auth=(self.user_name,self.password)
        while not q.empty():
            file_part=q.get()
            number=file_part[0]
            offset=file_part[1]
            chunk=file_part[2]
            print("Uploading chunk "+number+" of "+str(chunk)+" bytes")
            r=requests.put(upl+'/'+number,auth=auth,headers=headers,data=self._read_in_chunk(f,offset,chunk))
            if not ( r.status_code>=200 and r.status_code<300 ):
                print("Unable to upload "+self.file,file=sys.stderr)
                print("Error code: "+str(r.status_code),file=sys.stderr)
                q.task_done()
                sys.exit(2)
            else:
                print("Chunk "+number+" successfully uploaded")
            q.task_done()

    def _move_to_destination(self,sz,upl,dst):
        headers={'OC-Total-Length':str(sz),'Destination':dst}
        auth=(self.user_name,self.password)
        r=requests.request('MOVE',upl+'/.file',auth=auth, headers=headers)
        if r.status_code==504:
            not_there_yet=True
            while not_there_yet==True:
                time.sleep(60)
                r=requests.request('PROPFIND',dst,auth=auth)
                if r.status_code!=404: not_there_yet=False
        elif not ( r.status_code>=200 and r.status_code<300 ):
            print("Unable to move "+upl,file=sys.stderr)
            print("Error code: "+str(r.status_code),file=sys.stderr)
            print(r.content, file=sys.stderr)
            sys.exit(2)

    def _assemble_file(self):

        s=re.compile(self.file+'-[0-9]{5}.*')
        l=sorted(os.listdir())
        f=open(self.file,"wb")

        for o in l:
            if s.match(o)!=None:
                g=open(o,'rb')
                data=bytes(g.read())
                g.close()
                os.remove(o)
                f.write(data)     
        f.close()

    def _download(self,q,sz,dwnl,file_name):

        auth=(self.user_name,self.password)
        while not q.empty():
            file_part=q.get()
            number=file_part[0]
            offset=file_part[1]
            chunk=file_part[2]
            print("Downloading chunk "+number+" of "+str(chunk)+" bytes")

            end = min(offset + chunk - 1, sz - 1)
            headers = {'Range': f'bytes={offset}-{end}'}
            r = requests.get(dwnl, headers=headers, auth=auth)
            if r.status_code == 206:
                with open(file_name+'-'+str(number),'wb') as f:
                    f.write(bytes(r.content))
                    f.close()
                print(f"Downloaded bytes {offset}-{end}")
                print("Chunk "+number+" successfully downloaded")
            else:
                print("Unable to download "+filename,file=sys.stderr)
                print("Error code: "+str(r.status_code),file=sys.stderr)
                q.task_done()
                sys.exit(2)
            q.task_done()
