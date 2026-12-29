// Node 18+, no npm packages. Run from the project directory after go build.
const fs = require('node:fs'), net = require('node:net'), crypto = require('node:crypto')
const path = require('node:path'), os = require('node:os')
const {spawn} = require('node:child_process')
const {setTimeout: sleep} = require('node:timers/promises')
const exe = path.resolve(process.platform === 'win32' ? 'croc.exe' : 'croc')
const root = fs.mkdtempSync(path.join(os.tmpdir(), 'croc-ban3-'))
const A='127.0.0.2', B='127.0.0.3', proxy='127.0.0.4'
const size = Number(process.env.TEST_MIB || 200)
const hash = file => crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex')
const testFile = path.join(root,'test.bin')
const fixture = fs.openSync(testFile,'w')
for(let i=0;i<size;i++) fs.writeSync(fixture,crypto.randomBytes(1048576))
fs.closeSync(fixture)
const original = hash(testFile)
console.log('Source', size, 'MiB', original, root)
const results={}
async function run(mode){
 const children=[],servers=[],sockets=new Set()
 const dest=path.join(root,mode)
 fs.mkdirSync(dest)
 let killed=0
 const secret=crypto.randomBytes(10).toString('hex')
 const start=(args,cwd=root)=>{
  const p=spawn(exe,args,{cwd,windowsHide:true,env:{...process.env,CROC_SECRET:secret},stdio:['ignore','pipe','pipe']})
  children.push(p)
  p.log=''
  for(const s of [p.stdout,p.stderr]) s.on('data',b=>p.log+=b.toString())
  return p
 }
 const wait=async (test,ms)=>{
  const until=Date.now()+ms
  while(!test()){
   const dead=children.find(p=>p.exitCode!==null && !p.killed && p.exitCode!==0)
   if(dead || Date.now()>until) throw Error(dead?'process failed':'timeout')
   await sleep(40)
  }
 }
 try {
  const slow=mode==='slowB'
  if(slow) for(let port=9109;port<=9113;port++){
   const server=net.createServer(client=>{
    const back=net.connect(port,B)
    for(const s of [client,back]){
     sockets.add(s)
     s.on('error',()=>s.destroy())
     s.on('close',()=>{sockets.delete(s);(s===client?back:client).destroy()})
    }
    back.pipe(client)
    if(port===9109){client.pipe(back);return}
    // Limit each upload to about 1 MiB/s, including the relay handshake.
    client.on('data',b=>{
     client.pause()
     setTimeout(()=>{if(!back.destroyed)back.write(b,()=>client.resume())},1000*b.length/1048576)
    })
   })
   await new Promise((ok,fail)=>server.once('error',fail).listen(port,proxy,ok))
   servers.push(server)
  }
  const b=['single','absent'].includes(mode)?null:start(['relay','--host',B,'--ports','9109,9110,9111,9112,9113'])
  const a=start(['relay','--host',A,...(mode==='single'?[]:['--peers',(slow?proxy:B)+':9109'])])
  await sleep(1050)
  const common=['--ignore-stdin','--disable-clipboard','--relay',A+':9009']
  const kill=mode.startsWith('kill')
  const folder=mode==='folder'
  if(folder){
   fs.mkdirSync(path.join(root,'sample','sub'),{recursive:true})
   for(const n of [0,1,32769,2400000])fs.writeFileSync(path.join(root,'sample','sub',n+'.bin'),crypto.randomBytes(n))
  }
  if(mode==='resume'){
   const buf=fs.readFileSync(testFile)
   buf.fill(0,0,65536);buf.fill(0,131072,229376);buf.fill(0,buf.length-32768)
   fs.writeFileSync(path.join(dest,'test.bin'),buf)
  }
  const sender=start([...common,...(kill?['--throttleUpload','5M']:[]),...(folder?['--no-compress']:[]),'send','--no-local',folder?'sample':'test.bin'])
  await wait(()=>sender.log.includes('Code is:'),30000)
  await sleep(650)
  const receiver=start([...common,'--yes','--overwrite'],dest)
  await wait(()=>{
   if(kill && !killed){
    const pc=Array.from(receiver.log.matchAll(/(\d+)%/g)).at(-1)
    if(pc && Number(pc[1])>=30){
     killed=Number(pc[1])
     if(killed>=80 || !(mode==='killA'?a:b).kill('SIGKILL'))throw Error('missed kill')
     console.log(mode,'stopped at', killed+'%')
    }
   }
   return sender.exitCode===0 && receiver.exitCode===0
  },150000)
  if(kill && !killed)throw Error('no relay was stopped')
  if(folder){
   for(const n of [0,1,32769,2400000]){
    const file=path.join('sample','sub',n+'.bin')
    if(hash(path.join(root,file))!==hash(path.join(dest,file)))throw Error('folder mismatch')
   }
  }else if(hash(path.join(dest,'test.bin'))!==original)throw Error('SHA-256 mismatch')
  const rows=Array.from(sender.log.matchAll(/127\.0\.0\.\d+:(?:9009|9109)\s+([\d.]+)\s+([\d.]+)%\s+([\d.]+)/g),m=>m.slice(1).map(Number))
  if(mode==='single' ? rows.length!==0 : rows.length!==2)throw Error('incorrect report')
  if((kill || mode==='both' || slow) && rows.some(r=>!r[0]))throw Error('missing traffic')
  if(mode==='absent' && rows[1][0]!==0)throw Error('unexpected peer traffic')
  if(slow && (rows[1][2]>=rows[0][2] || rows[1][1]>=(results.both?.[1][1]||50)*0.7))throw Error('adaptation failed')
  results[mode]=rows
  console.log('PASS',mode,'SHA-256 OK, both exited 0, [MB, %, avg KiB]',rows)
 }catch(err){
  for(const p of children)console.error(p.log.slice(-1500))
  throw err
 }finally{
  for(const p of children)if(p.exitCode===null && !p.killed)p.kill('SIGKILL')
  for(const s of sockets)s.destroy()
  for(const server of servers)server.close()
  await sleep(350)
 }
}
async function main(){
 for(const m of (process.argv.length>2?process.argv.slice(2):['both','killA','killB','slowB','single','absent','folder','resume'])){
  if(!['both','killA','killB','slowB','single','absent','folder','resume'].includes(m))throw Error('unknown test')
  await run(m)
 }
 fs.rmSync(root,{recursive:true,force:true})
}
main().catch(err=>{console.error(err);process.exitCode=1})
